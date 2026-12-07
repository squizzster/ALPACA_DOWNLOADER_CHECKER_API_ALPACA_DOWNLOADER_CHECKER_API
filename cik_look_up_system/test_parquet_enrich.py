"""Regression tests for the generation-bound CIK Parquet enrichment boundary."""

import gzip
import hashlib
import json
import sqlite3
import tempfile
from datetime import datetime
from importlib.util import find_spec
from pathlib import Path
from unittest import SkipTest, TestCase

if find_spec("pyarrow") is None:
    raise SkipTest("install requirements-bloodhound.txt for Parquet enrichment tests")

import pyarrow as pa
import pyarrow.parquet as pq
from meta_plan import canonical, export_binding
from parquet_enrich import EnrichmentError, _export_listing_spans, enrich
from parquet_filter import qualifying_rows

from bloodhound_app.alpaca_to_bloodhound import BLOODHOUND_SCHEMA


class ParquetEnrichmentTests(TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.public_id = "a" * 64
        self.series_id = 991
        self.source = self.root / "source.parquet"
        self.source_report = self.root / "source.parquet.report.json"
        self.meta = self.root / "metadata"
        self.meta.mkdir()
        self.manifest_path = self.meta / "manifest.json"
        self.database = self.root / "observations.sqlite3"
        self.output = self.root / "enriched.parquet"
        self.generation = "generation-one"

    @staticmethod
    def row(day, symbol, *, cik=None):
        return {
            "date": datetime.fromisoformat(day),
            "ohlcv_series_id": 991,
            "symbol": symbol,
            "cik": cik,
            "security_type": "unknown",
            "exchange": "unknown",
            "adjusted_open": 10.0,
            "adjusted_high": 11.0,
            "adjusted_low": 9.0,
            "adjusted_close": 10.0,
            "raw_close": 10.0,
            "volume": 2.0,
            "dollar_volume": 20.0,
            "adjustment_ratio": 1.0,
            "split_adjustment_ratio": 1.0,
        }

    def write_source(self, *, existing_cik=None):
        rows = [
            self.row("2020-01-02", "OLD", cik=existing_cik),
            self.row("2020-01-03", "OLD"),
            self.row("2020-01-06", "NEW"),
            self.row("2020-01-07", "NEW"),
        ]
        schema = BLOODHOUND_SCHEMA.with_metadata({b"source": b"accepted"})
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), self.source, row_group_size=2)
        content = self.source.read_bytes()
        report = {
            "application": {"name": "test"},
            "catalogue": {"generation": self.generation},
            "created_utc": "2026-11-30T00:00:00+00:00",
            "date_filter": {"start": None, "end": None, "inclusive": True},
            "histories": [
                {
                    "public_id": self.public_id,
                    "ohlcv_series_id": self.series_id,
                    "status": "exported",
                    "first_session": "2020-01-02",
                    "last_session": "2020-01-07",
                    "dated_symbols": ["OLD", "NEW"],
                    "output_rows": 4,
                }
            ],
            "histories_discovered": 1,
            "histories_exported": 1,
            "histories_rejected": 0,
            "input_format": "alpaca_online_catalogue",
            "metadata_policy": {},
            "omitted_histories": [],
            "output_bytes": len(content),
            "output_file": str(self.source),
            "output_rows": 4,
            "output_sha256": hashlib.sha256(content).hexdigest(),
            "output_written": True,
            "serialized_validation": {"rows": 4},
            "status": "complete",
            "version": "test",
        }
        self.source_report.write_text(json.dumps(report), encoding="utf-8")

    def write_metadata(self, *, generation=None):
        manifest = {
            "schema": "alpaca.security_metadata",
            "version": 4,
            "catalogue_generation": generation or self.generation,
            "selection": {"kind": "all_online"},
            "identity_count": 1,
            "records_file": "securities.jsonl.gz",
            "extensions": ["asset_snapshots"],
        }
        self.manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        record = {
            "public_id": self.public_id,
            "ticker_ranges": [
                {"ticker": "OLD", "first_session": "2020-01-02", "last_session": "2020-01-03"},
                {"ticker": "NEW", "first_session": "2020-01-06", "last_session": "2020-01-07"},
            ],
        }
        with gzip.open(self.meta / "securities.jsonl.gz", "wt", encoding="utf-8") as stream:
            stream.write(json.dumps(record) + "\n")
        return manifest

    def write_database(self, manifest, *, ambiguous=False):
        binding = export_binding(manifest)
        connection = sqlite3.connect(self.database)
        connection.executescript(
            """
            PRAGMA user_version=3;
            CREATE TABLE metadata_exports(
                export_id TEXT PRIMARY KEY, catalogue_generation TEXT NOT NULL,
                source_selection_json TEXT NOT NULL, identity_count INTEGER NOT NULL,
                manifest_json TEXT NOT NULL
            );
            CREATE TABLE imports(
                source TEXT PRIMARY KEY, plan_id TEXT NOT NULL, imported_at TEXT NOT NULL,
                summary_json TEXT NOT NULL, export_id TEXT, meta_export_path TEXT
            );
            CREATE TABLE observations(
                id INTEGER PRIMARY KEY, provider TEXT NOT NULL, ticker TEXT NOT NULL,
                query_date TEXT NOT NULL, version_int INTEGER NOT NULL,
                is_current_version INTEGER NOT NULL, received_at_utc TEXT,
                last_checked_at_utc TEXT, disposition TEXT NOT NULL, cik TEXT,
                composite_figi TEXT, share_class_figi TEXT, security_type TEXT,
                primary_exchange TEXT, active INTEGER, name TEXT,
                result_digest TEXT NOT NULL, result_json TEXT NOT NULL
            );
            CREATE TABLE lineage_links(
                source TEXT NOT NULL, range_id TEXT NOT NULL, public_id TEXT NOT NULL,
                observation_id INTEGER NOT NULL, range_json TEXT NOT NULL
            );
            """
        )
        source = str(self.root / "run")
        connection.execute(
            "INSERT INTO metadata_exports VALUES(?,?,?,?,?)",
            (
                binding["export_id"],
                binding["catalogue_generation"],
                canonical(binding["source_selection"]),
                1,
                canonical(manifest),
            ),
        )
        connection.execute(
            "INSERT INTO imports VALUES(?,?,?,?,?,?)",
            (source, "plan", "now", "{}", binding["export_id"], str(self.manifest_path)),
        )

        observations = [
            (1, "OLD", "2020-01-02", "0000000001", "OLD-C", "OLD-S", "CS", "XNYS", "Old Corp"),
            (2, "NEW", "2020-01-07", "0000000002", "NEW-C", "NEW-S", "PFD", "XNAS", "New Corp"),
        ]
        if ambiguous:
            observations.append(
                (3, "OLD", "2020-01-03", "0000000099", "OLD-C", "OLD-S", "CS", "XNYS", "Old Corp")
            )
        for identifier, ticker, query_date, cik, composite, share, kind, exchange, name in observations:
            connection.execute(
                "INSERT INTO observations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    identifier,
                    "massive",
                    ticker,
                    query_date,
                    1,
                    1,
                    "now",
                    "now",
                    "cik_found",
                    cik,
                    composite,
                    share,
                    kind,
                    exchange,
                    1,
                    name,
                    f"digest-{identifier}",
                    "{}",
                ),
            )
        old_range = {
            "public_id": self.public_id,
            "ticker": "OLD",
            "first_session": "2020-01-02",
            "last_session": "2020-01-03",
            "selection_kind": "historical",
        }
        active_range = {
            "public_id": self.public_id,
            "ticker": "NEW",
            "last_session": "2020-01-07",
            "selection_kind": "active",
        }
        connection.execute(
            "INSERT INTO lineage_links VALUES(?,?,?,?,?)",
            (source, "old", self.public_id, 1, canonical(old_range)),
        )
        connection.execute(
            "INSERT INTO lineage_links VALUES(?,?,?,?,?)",
            (source, "new", self.public_id, 2, canonical(active_range)),
        )
        if ambiguous:
            connection.execute(
                "INSERT INTO lineage_links VALUES(?,?,?,?,?)",
                (source, "old-second-date", self.public_id, 3, canonical(old_range)),
            )
        connection.commit()
        connection.close()

    def build(self, *, existing_cik=None, ambiguous=False):
        self.write_source(existing_cik=existing_cik)
        manifest = self.write_metadata()
        self.write_database(manifest, ambiguous=ambiguous)
        return enrich(
            bloodhound_report=self.source_report,
            meta_export=self.manifest_path,
            database=self.database,
            output=self.output,
            workspace_root=self.root,
        )

    def test_populates_every_row_by_full_ticker_section_and_preserves_prices(self):
        source_digest = hashlib.sha256(self.source.read_bytes()).hexdigest() if self.source.exists() else None
        report = self.build()
        if source_digest is None:
            source_digest = report["cik_enrichment"]["source_output_sha256"]
        table = pq.read_table(self.output)
        self.assertEqual(table["cik"].to_pylist(), ["0000000001"] * 2 + ["0000000002"] * 2)
        self.assertEqual(table["company_name"].to_pylist(), ["Old Corp"] * 2 + ["New Corp"] * 2)
        self.assertEqual(table["security_type"].to_pylist(), ["CS"] * 2 + ["PFD"] * 2)
        self.assertEqual(table["exchange"].to_pylist(), ["XNYS"] * 2 + ["XNAS"] * 2)
        self.assertEqual(table["raw_close"].to_pylist(), [10.0] * 4)
        self.assertEqual(hashlib.sha256(self.source.read_bytes()).hexdigest(), source_digest)
        self.assertEqual(report["cik_enrichment"]["ticker_section_count"], 2)
        self.assertEqual(report["cik_enrichment"]["fields"]["cik"]["rows_filled"], 4)
        adjacent = json.loads(Path(str(self.output) + ".report.json").read_text())
        self.assertEqual(adjacent["output_sha256"], hashlib.sha256(self.output.read_bytes()).hexdigest())
        metadata = pq.ParquetFile(self.output).schema_arrow.metadata
        self.assertEqual(metadata[b"cik_catalogue_generation"], self.generation.encode())

    def test_distinct_section_values_remain_unresolved_without_blocking_other_fields(self):
        report = self.build(ambiguous=True)
        table = pq.read_table(self.output)
        self.assertEqual(table["cik"].to_pylist(), [None, None, "0000000002", "0000000002"])
        self.assertEqual(table["company_name"].to_pylist(), ["Old Corp"] * 2 + ["New Corp"] * 2)
        self.assertEqual(report["cik_enrichment"]["ambiguous_sections_by_field"]["cik"], 1)

    def test_listing_point_survives_missed_reference_without_labeling_the_otc_tail(self):
        self.write_source()
        manifest = self.write_metadata()
        manifest["extensions"].append("historical_listings")
        self.manifest_path.write_text(json.dumps(manifest))
        records = self.meta / manifest["records_file"]
        with gzip.open(records, "rt") as stream:
            record = json.loads(stream.readline())
        record["historical_listings"] = [
            {
                "symbol": "NEW",
                "first_session": "2020-01-06",
                "last_session": "2020-01-07",
                "status": "sampled",
                "observations": [{"session": "2020-01-06", "tape": "C", "exchange": "NASDAQ"}],
            }
        ]
        with gzip.open(records, "wt") as stream:
            stream.write(json.dumps(record) + "\n")
        self.write_database(manifest)
        with sqlite3.connect(self.database) as db:
            db.execute(
                "UPDATE observations SET cik=NULL, primary_exchange=NULL, security_type=NULL WHERE ticker='NEW'"
            )

        def publish(path):
            enrich(
                bloodhound_report=self.source_report,
                meta_export=self.manifest_path,
                database=self.database,
                output=path,
                workspace_root=self.root,
            )
            return pq.read_table(path)

        table = publish(self.output)
        self.assertEqual(table["exchange"].to_pylist(), ["XNYS", "XNYS", "XNAS", "unknown"])
        self.assertEqual(table["cik"].to_pylist()[-2:], [None, None])
        self.assertEqual(sum(len(qualifying_rows(batch)) for batch in table.to_batches()), 2)
        with sqlite3.connect(self.database) as db:
            db.execute(
                "UPDATE observations SET query_date='2020-01-08', cik='0000000002', "
                "primary_exchange='XNYS', security_type='CS' WHERE ticker='NEW'"
            )
        table = publish(self.root / "different-venue.parquet")
        self.assertEqual(table["exchange"].to_pylist()[-2:], ["XNAS", "unknown"])
        self.assertEqual(table["cik"].to_pylist()[-2:], [None, None])
        with sqlite3.connect(self.database) as db:
            db.execute("UPDATE observations SET primary_exchange='XNAS' WHERE ticker='NEW'")
        table = publish(self.root / "matching-venue.parquet")
        self.assertEqual(table["exchange"].to_pylist()[-2:], ["XNAS", "unknown"])
        self.assertEqual(table["cik"].to_pylist()[-2:], ["0000000002", None])
        self.assertEqual(sum(len(qualifying_rows(batch)) for batch in table.to_batches()), 3)
        with sqlite3.connect(self.database) as db:
            db.execute(
                "UPDATE observations SET query_date='2020-01-06', cik='0000000002', "
                "primary_exchange='XNAS', security_type='CS' WHERE ticker='NEW'"
            )
        table = publish(self.root / "updated.parquet")
        self.assertEqual(table["exchange"].to_pylist(), ["XNYS", "XNYS", "XNAS", "unknown"])
        self.assertEqual(table["cik"].to_pylist()[-2:], ["0000000002", None])
        self.assertEqual(sum(len(qualifying_rows(batch)) for batch in table.to_batches()), 3)
        self.assertEqual(table["raw_close"].to_pylist(), [10.0] * 4)

        record["historical_listings"][0]["observations"].append(
            {"session": "2020-01-07", "tape": "A", "exchange": "NYSE"}
        )
        with gzip.open(records, "wt") as stream:
            stream.write(json.dumps(record) + "\n")
        with sqlite3.connect(self.database) as db:
            db.execute(
                "UPDATE observations SET query_date='2020-01-07', primary_exchange='XNYS' WHERE ticker='NEW'"
            )
        table = publish(self.root / "exchange-transfer.parquet")
        self.assertEqual(table["exchange"].to_pylist()[-2:], ["XNAS", "XNYS"])
        self.assertEqual(table["cik"].to_pylist()[-2:], ["0000000002", "0000000002"])
        self.assertEqual(table["security_type"].to_pylist()[-2:], ["CS", "CS"])

    def test_current_snapshot_can_bound_a_new_tail_only_after_the_assessed_end(self):
        section = {"ticker": "NEXT", "first_session": "2020-01-02", "last_session": "2020-01-09"}
        assessed = {
            "symbol": "NEXT",
            "first_session": "2020-01-02",
            "last_session": "2020-01-06",
            "observations": [
                {"session": "2020-01-02", "tape": "C", "exchange": "NASDAQ"},
                {"session": "2020-01-06", "tape": "C", "exchange": "NASDAQ"},
            ],
        }
        snapshot = {
            "symbol": "NEXT",
            "exchange": "NASDAQ",
            "status": "active",
            "observed_at": "2020-01-10T00:30:00+00:00",
        }
        security = {
            "coverage": {"last_session": "2020-01-09"},
            "historical_listings": [assessed],
            "asset_snapshots": [snapshot],
        }
        known = (("2020-01-02", "2020-01-06", "XNAS"),)
        self.assertEqual(
            _export_listing_spans(security, section), (*known, ("2020-01-07", "2020-01-09", "XNAS"))
        )
        snapshot["exchange"] = "OTC"
        self.assertEqual(_export_listing_spans(security, section), known)
        snapshot["exchange"] = "NASDAQ"
        snapshot["observed_at"] = "2020-01-09T00:30:00+00:00"
        self.assertEqual(_export_listing_spans(security, section), known)
        snapshot["observed_at"] = "2020-01-10T00:30:00+00:00"
        assessed["last_session"] = "2020-01-07"
        self.assertEqual(_export_listing_spans(security, section), known)

    def test_preexisting_conflict_aborts_without_publishing_a_pair(self):
        with self.assertRaisesRegex(EnrichmentError, "existing cik conflicts"):
            self.build(existing_cik="DIFFERENT")
        self.assertFalse(self.output.exists())
        self.assertFalse(Path(str(self.output) + ".report.json").exists())

    def test_generation_mismatch_fails_before_opening_source_parquet(self):
        self.write_source()
        manifest = self.write_metadata(generation="generation-two")
        self.write_database(manifest)
        self.source.write_bytes(b"not parquet")
        with self.assertRaisesRegex(EnrichmentError, "catalogue generations must match"):
            enrich(
                bloodhound_report=self.source_report,
                meta_export=self.manifest_path,
                database=self.database,
                output=self.output,
                workspace_root=self.root,
            )


if __name__ == "__main__":
    import unittest

    unittest.main()

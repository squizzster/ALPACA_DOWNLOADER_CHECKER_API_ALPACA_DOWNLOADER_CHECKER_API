"""Filtered-export trust, historical selection, and delivery regressions."""

import json
import stat
import tempfile
from datetime import datetime
from importlib.util import find_spec
from pathlib import Path
from unittest import SkipTest, TestCase, mock

if find_spec("pyarrow") is None:
    raise SkipTest("install requirements-bloodhound.txt for Parquet filter tests")

import pyarrow as pa
import pyarrow.parquet as pq
from parquet_filter import CRITERIA, deliver, export

from bloodhound_app.alpaca_to_bloodhound import BLOODHOUND_SCHEMA


class ParquetFilterTests(TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "source.parquet"
        self.selector = self.root / "source.parquet.report.json"
        self.output = self.root / "filtered.parquet"
        self.schema = BLOODHOUND_SCHEMA.with_metadata(
            {b"cik_catalogue_generation": b"accepted", b"custom": b"keep"}
        )
        rows = []
        # One renamed security plus a separate departed security. Neither status nor recency selects them.
        for identifier, symbol, day, exchange, kind, cik in (
            (11, "OLD", "2018-01-02", "XNYS", "CS", "0001"),
            (11, "NEW", "2026-12-04", "XNAS", "CS", "0001"),
            (22, "DEPARTED", "2018-01-03", "XNYS", "CS", "0002"),
            (33, "ETF", "2018-01-03", "XNAS", "ETF", "0003"),
            (44, "OTC", "2018-01-03", "OTC", "CS", "0004"),
            (55, "NOCIK", "2018-01-03", "XNAS", "CS", None),
            (66, "BLANK", "2018-01-03", "XNYS", "CS", " \t"),
            (11, "NEW", "2026-12-03", "OTC", "CS", "0001"),
        ):
            row = {field.name: 10.125 for field in BLOODHOUND_SCHEMA if pa.types.is_floating(field.type)}
            row.update(
                date=datetime.fromisoformat(day),
                ohlcv_series_id=identifier,
                symbol=symbol,
                exchange=exchange,
                security_type=kind,
                cik=cik,
            )
            rows.append(row)
        self.table = pa.Table.from_pylist(rows, schema=self.schema)
        pq.write_table(self.table, self.source, row_group_size=2)
        self.selector.write_text(
            json.dumps(
                {
                    "status": "complete",
                    "output_written": True,
                    "input_format": "alpaca_online_catalogue",
                    "output_file": str(self.source),
                    "output_sha256": "a" * 64,
                    "catalogue": {"generation": "accepted"},
                    "cik_enrichment": {"catalogue_generation": "accepted"},
                }
            )
        )

    def test_historical_inactive_rows_and_renames_preserve_exact_values_and_metadata(self):
        real_parquet = pq.ParquetFile
        opened = []

        def open_once(path, *args, **kwargs):
            opened.append(Path(path))
            return real_parquet(path, *args, **kwargs)

        with mock.patch("parquet_filter.pq.ParquetFile", side_effect=open_once):
            report = export(selector=self.selector, output=self.output)
        self.assertEqual(opened.count(self.source), 1)
        self.assertEqual(len(opened), 2)  # Source assembly and newly produced output footer only.
        self.assertEqual(report["securities"], 2)
        self.assertEqual(report["output_rows"], 3)
        self.assertEqual(report["source"]["output_sha256"], "a" * 64)  # Never rehash source.
        actual = pq.read_table(self.output)
        self.assertTrue(actual.equals(self.table.slice(0, 3), check_metadata=True))
        self.assertEqual(json.loads(Path(str(self.output) + ".report.json").read_text()), report)

    def test_count_membership_is_carried_without_upstream_report_or_identity_recalculation(self):
        plan = self.root / "count.json"
        plan.write_text(
            json.dumps(
                {
                    "schema": "alpaca.filtered_parquet_count",
                    "criteria": CRITERIA,
                    "source_parquet": str(self.source),
                    "source_report": str(self.selector),
                    "catalogue_generation": "accepted",
                    "selected_series_ids": ["11", "22"],
                    "counts": {"common_stock_with_cik": {"securities": 2, "price_rows": 3}},
                }
            )
        )
        self.selector.unlink()
        with mock.patch("parquet_filter.pc.unique", side_effect=AssertionError("repeated membership discovery")):
            report = export(selector=plan, output=self.output, counted=True)
        self.assertEqual(report["securities"], 2)
        self.assertEqual(report["output_rows"], 3)

    def test_incompatible_generation_fails_before_source_rows(self):
        value = json.loads(self.selector.read_text())
        value["catalogue"]["generation"] = "new"
        value["cik_enrichment"]["catalogue_generation"] = "new"
        self.selector.write_text(json.dumps(value))
        with mock.patch("parquet_filter.qualifying_rows", side_effect=AssertionError("read source rows")):
            with self.assertRaisesRegex(ValueError, "generation"):
                export(selector=self.selector, output=self.output)
        self.assertFalse(self.output.exists())
        self.assertFalse(Path(str(self.output) + ".report.json").exists())

    def test_existing_output_is_preserved_without_source_reads(self):
        self.output.write_bytes(b"keep")
        with mock.patch("parquet_filter.load_selection", side_effect=AssertionError("reopened selector")):
            with self.assertRaises(FileExistsError):
                export(selector=self.selector, output=self.output)
        self.assertEqual(self.output.read_bytes(), b"keep")

    def test_publication_interruption_cleans_unselected_output(self):
        import os

        real_link = os.link

        def interrupt_report(source, target):
            if str(target).endswith(".report.json"):
                raise KeyboardInterrupt
            return real_link(source, target)

        with mock.patch("parquet_filter.os.link", side_effect=interrupt_report):
            with self.assertRaises(KeyboardInterrupt):
                export(selector=self.selector, output=self.output)
        self.assertFalse(self.output.exists())
        self.assertFalse(Path(str(self.output) + ".report.json").exists())
        self.assertEqual(list(self.root.glob(".parquet-filter-*")), [])

    def test_delivery_publishes_same_pair_read_only_and_refuses_overwrite(self):
        report = export(selector=self.selector, output=self.output)
        target = Path(deliver(report, self.root / "delivery"))
        self.assertEqual(target.read_bytes(), self.output.read_bytes())
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o444)
        copied_report = Path(str(target) + ".report.json")
        self.assertEqual(stat.S_IMODE(copied_report.stat().st_mode), 0o444)
        self.assertEqual(json.loads(copied_report.read_text()), report)
        with mock.patch(
            "parquet_filter.digest_new_output", side_effect=AssertionError("reauthenticated export")
        ):
            with self.assertRaises(FileExistsError):
                deliver(report, target.parent)

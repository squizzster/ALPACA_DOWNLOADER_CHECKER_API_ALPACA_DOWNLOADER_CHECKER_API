"""Offline partition/plan tests with explicit forbidden source and HTTP work."""

import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from lookup import ROOT, batch_request_for, cache_name
from prepare import prepare_lists


class PreparationTests(unittest.TestCase):
    def setUp(self):
        parent = ROOT / "test_tmp"
        parent.mkdir(exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=parent)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.through = "2026-11-27"

    def security(self, public_id, ticker, *, end="2026-11-27", status="active", tradable=True):
        return {
            "public_id": public_id,
            "coverage": {"last_session": end},
            "ticker_ranges": [{"ticker": ticker, "first_session": "2020-01-02", "last_session": end}],
            "asset_snapshots": [
                {"symbol": ticker, "observed_at": "2026-11-28T00:00:00Z", "status": status, "tradable": tradable}
            ],
        }

    def export(self, records):
        manifest = {
            "schema": "alpaca.security_metadata",
            "version": 3,
            "records_file": "securities.jsonl.gz",
            "extensions": ["asset_snapshots"],
            "catalogue_generation": "generation",
            "selection": {"kind": "all_online"},
            "identity_count": len(records),
        }
        path = self.root / "manifest.json"
        path.write_text(json.dumps(manifest))
        with gzip.open(self.root / "securities.jsonl.gz", "wt") as stream:
            for record in records:
                stream.write(json.dumps(record) + "\n")
        return path

    def test_partition_preserves_reused_labels_history_and_all_remaining_dispositions(self):
        current = self.security("current", "BBBY")
        current["ticker_ranges"].insert(
            0, {"ticker": "OLD", "first_session": "2010-01-04", "last_session": "2019-12-31"}
        )
        records = [
            current,
            self.security("old", "BBBY", end="2023-05-02", status="inactive"),
            self.security("stale", "STALE", end="2026-11-26"),
            self.security("no", "NO", tradable=False),
            self.security("a", "AAPL"),
        ]
        manifest = self.export(records)
        original_read = Path.read_text
        original_gzip = gzip.open
        reads = []

        def read(path, *args, **kwargs):
            reads.append(path)
            if path != manifest or len(reads) > 1:
                raise AssertionError("unselected or repeated boundary read")
            return original_read(path, *args, **kwargs)

        with (
            patch.object(Path, "read_text", read),
            patch("prepare.gzip.open", wraps=original_gzip) as opened,
            patch("lookup.fetch", side_effect=AssertionError("HTTP during preparation")),
            patch("lookup.Client.get", side_effect=AssertionError("HTTP/cache scan during preparation")),
        ):
            summary = prepare_lists(manifest, self.through, self.root / "out", batch_size=2)
        opened.assert_called_once_with(self.root / "securities.jsonl.gz", "rt", encoding="utf-8")
        self.assertEqual(summary["active_identity_count"], 2)
        self.assertEqual(summary["remaining_identity_count"], 3)
        self.assertEqual(summary["earlier_or_other_ranges_from_active_identities"], 1)
        self.assertEqual(summary["http_requests_made"], 0)
        active = json.loads((self.root / "out/active.json").read_text())
        remaining = json.loads((self.root / "out/remaining.json").read_text())
        self.assertEqual(active["tickers"], ["AAPL", "BBBY"])
        self.assertEqual(remaining["tickers"], ["BBBY", "NO", "STALE"])
        self.assertEqual({r["public_id"] for r in active["securities"]}, {"a", "current"})
        self.assertEqual({r["public_id"] for r in remaining["securities"]}, {"old", "no", "stale"})
        groups = json.loads((self.root / "out/dated_batches.json").read_text())["groups"]
        self.assertEqual([g["date"] for g in groups], ["2019-12-31", "2023-05-02", "2026-11-26", "2026-11-27"])
        for group in groups:
            request = group["batches"][0]["request"]
            self.assertIn("active=true", request)
            self.assertIn("date=" + group["date"], request)
        self.assertEqual(groups[0]["batches"][0]["securities"][0]["identity_partition"], "active")

    def test_accepted_label_is_not_recomputed_and_does_not_hide_new_labels(self):
        security = self.security("identity", "A")
        security["asset_snapshots"][0]["observed_at"] = "must-not-reparse-accepted-observation"
        security["ticker_ranges"].append(
            {"ticker": "Z", "first_session": self.through, "last_session": self.through}
        )
        security["asset_snapshots"].extend(self.security("identity", "Z")["asset_snapshots"])
        manifest = self.export([security])
        accepted = {
            "schema_version": 1,
            "kind": "active_batch",
            "source_manifest": str(manifest),
            "catalogue_generation": "generation",
            "last_session": self.through,
            "tickers": ["A"],
            "securities": [
                {
                    "public_id": "identity",
                    "ticker": "A",
                    "status": "active",
                    "tradable": True,
                    "last_session": self.through,
                    "asset_snapshots": security["asset_snapshots"][:1],
                }
            ],
        }
        feed = self.root / "accepted.json"
        feed.write_text(json.dumps(accepted))
        summary = prepare_lists(manifest, self.through, self.root / "out", accepted_feed=feed, batch_size=1)
        self.assertEqual(summary["accepted_selection_identities_reused"], 1)
        self.assertEqual(summary["active_ticker_count"], 2)
        plans = json.loads((self.root / "out/current_batches.json").read_text())["batches"]
        self.assertEqual(plans[0]["request"], batch_request_for(["A"]))
        self.assertEqual(plans[0]["cache_file"], cache_name(batch_request_for(["A"])))
        self.assertEqual(plans[0]["securities"], accepted["securities"])
        self.assertEqual(plans[1]["tickers"], ["Z"])

    def test_changed_binding_rejects_before_export_payload_read(self):
        manifest = self.export([self.security("id", "A")])
        feed = self.root / "accepted.json"
        feed.write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "kind": "active_batch",
                    "source_manifest": str(manifest),
                    "catalogue_generation": "different",
                    "last_session": self.through,
                    "securities": [],
                }
            )
        )
        with patch("prepare.gzip.open", side_effect=AssertionError("payload read for incompatible handoff")):
            with self.assertRaisesRegex(ValueError, "does not apply"):
                prepare_lists(manifest, self.through, self.root / "out", accepted_feed=feed)

    def test_request_date_and_active_flag_have_stable_distinct_hashes(self):
        a = batch_request_for(["MSFT", "AAPL"], session=self.through)
        b = batch_request_for(["AAPL", "MSFT", "AAPL"], session=self.through)
        self.assertEqual(a, b)
        self.assertNotEqual(cache_name(a), cache_name(batch_request_for(["AAPL", "MSFT"])))
        self.assertNotEqual(
            cache_name(a), cache_name(batch_request_for(["AAPL", "MSFT"], session=self.through, active=False))
        )
        self.assertEqual(a.split("?", 1)[1].split("&"), sorted(a.split("?", 1)[1].split("&")))

    def test_empty_and_missing_ranges_remain_explicit(self):
        security = self.security("no_ranges", "A")
        security["ticker_ranges"] = []
        manifest = self.export([security])
        summary = prepare_lists(manifest, self.through, self.root / "out")
        self.assertEqual(summary["active_identity_count"], 0)
        self.assertEqual(summary["remaining_identity_count"], 1)
        self.assertEqual(summary["identities_without_ranges"], ["no_ranges"])
        self.assertEqual(summary["planned_first_page_requests"], 0)

    def test_interrupted_publication_has_no_summary_and_existing_output_is_preserved(self):
        manifest = self.export([self.security("id", "A")])
        output = self.root / "out"
        from prepare import atomic_json

        def interrupted(path, value):
            if path.name == "remaining.json":
                raise KeyboardInterrupt
            atomic_json(path, value)

        with patch("prepare.atomic_json", interrupted):
            with self.assertRaises(KeyboardInterrupt):
                prepare_lists(manifest, self.through, output)
        self.assertTrue((output / "active.json").exists())
        self.assertFalse((output / "summary.json").exists())
        with patch.object(Path, "read_text", side_effect=AssertionError("read despite existing output")):
            with self.assertRaises(FileExistsError):
                prepare_lists(manifest, self.through, output)


if __name__ == "__main__":
    unittest.main()

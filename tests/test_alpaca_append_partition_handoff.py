"""Correction/lineage materialization is lent to the subsequent append owner."""

import unittest
from pathlib import Path
from unittest.mock import patch

from test_alpaca_durable_maintenance import (
    ActionCatalogueClient,
    ProcessInterrupted,
    fixture,
    rename,
    seed_group,
)
from test_alpaca_lineage_build import asset
from test_alpaca_pricing_download import FakeClient, bar
from test_alpaca_universe_update import CatalogueClient

from libs.alpaca_lineage_build import pipeline, refresh, storage, update
from libs.alpaca_lineage_build.context import accept_context
from libs.alpaca_pricing_download import acquire, download, handoff
from libs.alpaca_pricing_download import refresh as pricing_refresh
from libs.alpaca_pricing_download.download import read_pricing_views
from libs.alpaca_pricing_download.storage import load_source


class AppendPartitionHandoffTests(unittest.TestCase):
    def test_append_indexes_only_selected_partitions_on_creation_and_restore(self):
        from libs.alpaca_lineage_build import recovery_handoffs as held
        from libs.alpaca_lineage_build.contract import LineageError
        from libs.alpaca_pipeline.state import export_recovery, restore_recovery

        class NoScan(dict):
            def __iter__(self):
                raise AssertionError("scanned the operation inventory")

            items = keys = values = __iter__

            def get(self, binding, default=None):
                if binding[1][0] != "AAA":
                    raise AssertionError("visited an unselected peer")
                return super().get(binding, default)

        store = Path("/synthetic")
        source = {"symbol": "AAA", "boundaries": {"current_month": {"sha256": "one"}}}
        key = str(store / "end_of_day/pricing/AAA"), "current_month", "one"

        def check():
            selected = held._selected.get()
            token = held._selected.set(selected._replace(values=NoScan(selected.values)))
            try:
                result = held.append_partitions(store, ["AAA", "AAA"])
                self.assertEqual(result.keys(), {key})
                self.assertIs(result[key][0], original)
                self.assertEqual(held.append_partitions(store, source=source), result)
                self.assertFalse(held.append_partitions(store / "other", ["AAA"]))
                self.assertFalse(held.append_partitions(store, ["ABSENT"]))
                newer = {"symbol": "AAA", "boundaries": {"current_month": {"sha256": "two"}}}
                self.assertFalse(held.append_partitions(store, source=newer))
            finally:
                held._selected.reset(token)

        with held.operation(store):
            for i in range(500):
                held.remember_partition(store, str(i), "current_year", "peer", {}, document={})
            original = held.remember_partition(store, "AAA", "current_month", "one", {"all": ()}, document={})
            check()
            document = export_recovery(store, lambda item: item)
        with held.operation(store):
            restore_recovery(store, document, lambda item: item)
            check()
            held.remember_partition(store, "AAA", "current_month", "two", {})
            with self.assertRaisesRegex(LineageError, "lacks its publication document"):
                held.append_partitions(store, ["AAA"])
        with held.operation(store):
            self.assertFalse(held.append_partitions(store, ["AAA"]))

    def test_distinct_physical_views_share_exact_text_only_within_the_decoded_boundary(self):
        import gzip

        from libs.alpaca_pricing_download.contract import ADJUSTMENTS, VERSION, csv_bytes

        raw = ("2026-10-14T04:00:00Z", "11.0", "12.2", "10.1", "11.00", "9007199254740993.5", "23456", "11.0")
        adjusted = (raw[0], "5.50", "6.1", "5.05", "5.500", *raw[5:])
        doc = {
            "schema_version": VERSION,
            "symbol": "AAA",
            "boundary": "alpaca_pricing_current_month",
            "adjustments": [
                {"adjustment": view, "storage": "file", "file": "raw.gz" if view == "raw" else "adjusted.gz"}
                for view in ADJUSTMENTS
            ],
        }
        source = {
            "symbol": "AAA",
            "boundaries": {"current_month": {"manifest": "month/manifest.json", "sha256": "token"}},
        }
        bodies = {
            "raw.gz": gzip.compress(csv_bytes((raw,))),
            "adjusted.gz": gzip.compress(csv_bytes((adjusted,))),
        }

        def once(path, **kwargs):
            return bodies.pop(path.name)

        with patch.object(handoff, "read_artifact", new=once):
            views = handoff.load_published_boundary(
                Path("/synthetic"), source, "current_month", selected=True, accepted_document=doc
            )
        self.assertFalse(bodies)
        self.assertEqual(views["raw"], (raw,))
        self.assertEqual(views["all"], (adjusted,))
        self.assertIs(views["all"], views["split"])
        self.assertIsNot(views["raw"], views["all"])
        for field in (0, 5, 6):
            self.assertIs(views["raw"][0][field], views["all"][0][field])
        self.assertIs(views["raw"][0][1], views["raw"][0][7])

    def test_correction_dependency_consumes_daily_comparison_and_decoded_peer(self):
        with fixture() as case:
            case.store = seed_group(case)
            assets = {s: asset(s) for s in ("AAA", "BBB")}
            case.identity = ActionCatalogueClient(
                list(assets.values()), [rename()], exact={**assets, "111111111": assets["BBB"]}
            )
            case.live = {
                "AAA": [{**case.old[0], "v": 12345}, case.old[-1], bar("2026-10-19")],
                "BBB": [*case.old, bar("2026-10-19")],
            }
            read, opened = handoff.read_artifact, set()

            def once(path, **kwargs):
                key = path, kwargs["selector_sha256"]
                self.assertNotIn(key, opened, "materialized dependency partition reopened")
                opened.add(key)
                return read(path, **kwargs)

            with (
                patch.object(handoff, "read_artifact", side_effect=once),
                patch.object(
                    pricing_refresh, "fetch_history", side_effect=AssertionError("repeated comparison")
                ),
                patch.object(download, "fetch_history", side_effect=AssertionError("repeated comparison")),
            ):
                result = case.update("2026-10-20")
            self.assertTrue(result["complete"], result)
            self.assertEqual(result["pending_work"], 0)
            self.assertTrue(result["stages"]["serving_catalogue"]["complete"])
            self.assertTrue(any("BBB" in path.parts for path, _ in opened))
            self.assertCountEqual(
                [
                    (page["start"][:10], page["adjustment"], page["asof"])
                    for page in case.pages
                    if "BBB" in page["symbols"].split(",")
                ],
                [
                    ("2016-01-04", "all", "2026-10-17"),
                    ("2026-10-16", "all", "2026-10-17"),
                    ("2026-10-17", "raw", "2026-10-20"),
                    ("2026-10-17", "all", "2026-10-20"),
                ],
            )
            for rows in read_pricing_views(case.store, "BBB").values():
                self.assertEqual([row[0][:10] for row in rows], ["2016-01-04", "2026-10-16", "2026-10-19"])

    def test_interrupted_dependency_binds_daily_comparison_to_its_selected_advance(self):
        for change in (None, "generation", "mapping", "target", "route"):
            with self.subTest(change=change), fixture() as case:
                context = accept_context(case.store)
                case.live["AAA"] = [*case.old, bar("2026-10-19")]
                checked = refresh.refresh_existing(
                    case.store,
                    pricing_client=case.pricing,
                    identity_client=case.identity,
                    end_date="2026-10-20",
                    context=context,
                    on_ready=lambda ready: None,
                )
                self.assertTrue(checked["complete"], checked)
                prior = context.history_comparisons["AAA"]
                if change == "route":
                    context.cache_history(
                        "comparison",
                        "AAA",
                        (*prior, context.index["symbols"]["AAA"]["sha256"]),
                        context.history_scope("comparison", "AAA", prior),
                    )

                def advance(target):
                    return pipeline._select_dependency_suffixes(
                        case.store,
                        {"AAA": {"AAA", "BBB"}},
                        target,
                        index=context.index,
                        client=case.pricing,
                        context=context,
                        progress=None,
                        work_policy=None,
                        empty_suffixes=set(),
                    )

                case.pages.clear()
                with (
                    patch.object(download, "publish_acquired", side_effect=ProcessInterrupted),
                    self.assertRaises(ProcessInterrupted),
                ):
                    advance("2026-10-20")
                self.assertEqual([p["adjustment"] for p in case.pages], ["raw", "all"])
                case.pages.clear()
                if change in ("generation", "mapping"):
                    rows = [case.old[0], bar("2026-10-15"), case.old[-1]] if change == "generation" else case.old
                    download.download_pricing(
                        case.store,
                        "AAA",
                        "2026-10-17",
                        client=FakeClient(rows),
                        refresh_all=True,
                        mapping_asof="2019-01-01" if change == "mapping" else None,
                    )
                    case.live["AAA"] = [*rows, bar("2026-10-19")]
                if change == "route":
                    context.index["symbols"]["AAA"]["sha256"] = "b" * 64
                target = "2026-10-21" if change == "target" else "2026-10-20"
                with patch.object(acquire, "read_validator", wraps=acquire.read_validator) as validator:
                    result = advance(target)
                self.assertEqual(result["failed"], 0, result)
                self.assertEqual(validator.call_count, int(change in ("generation", "mapping", "target")))
                if change is None:
                    self.assertEqual(case.pages, [])
                    self.assertIs(context.pricing().approved_appends["AAA"].comparison, prior[2])
                else:
                    historical = [p for p in case.pages if p["start"][:10] < "2026-10-17"]
                    self.assertEqual([p["adjustment"] for p in historical], ["all", "all"])
                    self.assertEqual(len(case.pages), 2 if change == "route" else 4)
                    self.assertEqual(
                        {p["asof"] for p in case.pages}, {"2019-01-01" if change == "mapping" else target}
                    )
                for rows in read_pricing_views(case.store, "AAA").values():
                    self.assertEqual(rows[-1][0][:10], "2026-10-19")

    def test_new_lineage_bodies_cross_json_to_serving_without_rereads(self):
        with fixture() as case:
            case.records[:] = [asset("AAA")]
            case.identity = CatalogueClient(case.records)
            case.live["AAA"] = case.old + [bar("2026-10-19")]
            publish, read = storage.finish_publication, Path.read_bytes
            published = set()

            def completed(store, root, journal, **kwargs):
                result = publish(store, root, journal, **kwargs)
                published.update(root / relative for relative in journal["documents"])
                return result

            def no_reopen(path):
                self.assertNotIn(path, published, "completed lineage output reopened by its consumer")
                return read(path)

            with (
                patch.object(storage, "finish_publication", side_effect=completed),
                patch.object(Path, "read_bytes", no_reopen),
            ):
                result = case.update("2026-10-20")
            self.assertTrue(result["complete"], result)
            self.assertTrue(published)
            self.assertEqual(result["stages"]["serving_catalogue"]["checked_bars"], 8)

    def test_full_correction_then_append_reads_each_selected_payload_once(self):
        for added, target in (
            ("2026-10-19", "2026-10-20"),
            ("2026-11-02", "2026-11-03"),
            ("2027-01-04", "2027-01-05"),
        ):
            with self.subTest(target=target):
                self.check_correction_append(added, target)

    def check_correction_append(self, added, target):
        with fixture() as case:
            case.records[:] = [asset("AAA")]
            case.identity = CatalogueClient(case.records)
            case.live["AAA"] = [
                {**case.old[0], "v": 12345},
                case.old[-1],
                bar(added),
            ]
            read, opened = handoff.read_artifact, set()

            def once(path, **kwargs):
                key = str(path), kwargs.get("selector_sha256")
                self.assertNotIn(key, opened, "accepted decoded partition read again")
                opened.add(key)
                return read(path, **kwargs)

            with patch.object(handoff, "read_artifact", side_effect=once):
                result = case.update(target)
            self.assertTrue(result["complete"], result)
            self.assertEqual(result["pending_work"], 0)
            views = read_pricing_views(case.store, "AAA")
            for rows in views.values():
                self.assertEqual(rows[0][5], "12345")
                self.assertEqual(rows[-1][0][:10], added)

    def test_different_store_or_boundary_generation_cannot_supply_append_rows(self):
        with fixture() as case:
            case.records[:] = [asset("AAA")]
            case.identity = CatalogueClient(case.records)
            case.live["AAA"] = case.old + [bar("2026-10-19")]
            root = case.store / "end_of_day/pricing/AAA"
            source = load_source(root, "AAA")
            generation = source["boundaries"]["current_month"]["sha256"]
            stale = {
                (str(root), "current_month", "superseded"): (None, None),
                (str(root / "other-store"), "current_month", generation): (None, None),
            }
            with (
                patch.object(update, "append_partitions", return_value=stale),
                patch.object(handoff, "read_artifact", wraps=handoff.read_artifact) as reads,
            ):
                result = case.update("2026-10-20")
            self.assertTrue(result["complete"], result)
            self.assertTrue(reads.called, "changed applicability must select its actual assembly")
            for rows in read_pricing_views(case.store, "AAA").values():
                self.assertEqual(rows[-1][0][:10], "2026-10-19")


if __name__ == "__main__":
    unittest.main()

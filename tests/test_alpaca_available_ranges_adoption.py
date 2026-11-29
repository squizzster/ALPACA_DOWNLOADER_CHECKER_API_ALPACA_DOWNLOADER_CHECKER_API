"""Selected available-range adoption consumes completed serving checkpoints."""

import copy
from contextlib import ExitStack, closing
from unittest.mock import patch

import test_alpaca_serving_incremental as incremental
from test_alpaca_end_of_day_api import NativeCase, valid_bars
from test_alpaca_lineage_build import IdentityClient, asset
from test_alpaca_pricing_download import FakeClient

from alpaca_end_of_day import DataLibrary, StandaloneReaderError, standalone
from alpaca_end_of_day._standalone_group import GroupSnapshot
from libs.alpaca_lineage_build import storage as lineage
from libs.alpaca_lineage_build.pipeline import run_lineage
from libs.alpaca_pricing_download.download import download_pricing
from libs.alpaca_serving_catalogue import gap_absence, gaps, policy, producer, reuse, storage
from libs.common.sqlite_connections import connect_sqlite


class AvailableRangesAdoptionTests(NativeCase):
    def legacy_gap(self, *symbols):
        self.gap = self.bars[2]["t"][:10]
        self.sparse = self.bars[:2] + self.bars[3:]
        for symbol in symbols:
            self.add_symbol(symbol, self.sparse)

        def legacy(group, *args, **kwargs):
            return policy.evaluate(group, *args, **kwargs, preserve_gap_ranges=False)

        with patch.object(producer, "evaluate", side_effect=legacy):
            return self.bootstrap()

    def forbid_completed_work(self):
        stack = ExitStack()
        for target, name in (
            (standalone, "_rows"),
            (GroupSnapshot, "serving_histories"),
            (policy, "_bar_reasons"),
            (policy, "evaluate"),
            (producer, "evaluate"),
            (reuse, "validate_history_validation"),
            (gaps, "complete_presence"),
            (storage, "_late_bar_projection"),
        ):
            stack.enter_context(patch.object(target, name, side_effect=AssertionError(f"repeated {name}")))
        return stack

    def test_selected_online_range_expands_without_rechecking_or_changing_peer(self):
        data = self.legacy_gap("RECENT", "OTHER")
        (old_resolution,) = data.resolve_ticker("RECENT")
        old = self.catalogue_groups("RECENT", "OTHER")
        with self.forbid_completed_work():
            result = producer.adopt_available_gap_ranges(self.store, ("RECENT",))
            self.assertEqual(result["published_components"], 1)
            self.assertEqual(result["numerical_bars_checked"], 0)
            with patch.object(storage, "read_groups", side_effect=AssertionError("reopened completed body")):
                retry = producer.adopt_available_gap_ranges(self.store, ("RECENT",))
        self.assertEqual(retry["published_components"], 0)
        new = self.catalogue_groups("RECENT", "OTHER")
        self.assertEqual(old["OTHER"], new["OTHER"])
        self.assertEqual(old["RECENT"]["references"], new["RECENT"]["references"])
        self.assertEqual(old["RECENT"]["history_validation"], new["RECENT"]["history_validation"])
        controls = storage.controls(self.store)
        selected = controls["groups"]["RECENT"]
        self.assertEqual((selected["online_identities"], selected["ineligible_identities"]), (1, 0))
        self.assertEqual(selected["available_ranges_symbols"], ["RECENT"])
        self.assertEqual(selected["late_bar_repairs"]["sources"]["RECENT"]["sessions"], [self.gap])
        decision = new["RECENT"]["decisions"][0]
        self.assertEqual(decision["available_ranges_version"], 1)
        self.assertEqual(decision["unresolved_missing_sessions"], [self.gap])
        self.assertNotIn("publication_start_after_missing_session", decision)
        self.assertNotIn("supported_gap_suffix_version", decision)
        data = DataLibrary(store=self.store)
        security = data.get_security(old_resolution.public_id)
        self.assertEqual(security.first_session.isoformat(), self.sparse[0]["t"][:10])
        self.assertEqual(security.stored_session_count, len(self.sparse))
        self.assertEqual([day.isoformat() for day in security.unresolved_missing_sessions], [self.gap])
        self.assertEqual(security.explained_missing_sessions, ())
        self.assertEqual(len(data.resolve_ticker("RECENT")), 2)
        self.assertEqual(data.resolve_ticker("RECENT", on=self.gap), ())
        self.assertEqual(
            [bar.session.isoformat() for bar in data.get_history(security.public_id).bars],
            [row["t"][:10] for row in self.sparse],
        )
        with closing(connect_sqlite(storage.path(self.store), readonly=True)) as db:
            token = db.execute(
                "SELECT decision_generation FROM metadata_evidence WHERE group_key='RECENT'"
            ).fetchone()[0]
        self.assertEqual(token, new["RECENT"]["decision_generation"])

    def test_changed_lineage_rejects_before_reading_checkpoint_or_source(self):
        self.legacy_gap("RECENT")
        self.publish_change(lambda receipt, _: receipt.update(processed_through="2026-10-15"), "RECENT")
        with (
            patch.object(storage, "read_groups", side_effect=AssertionError("opened stale checkpoint")),
            patch.object(
                standalone.StandaloneReader, "_open_group", side_effect=AssertionError("opened source")
            ),
        ):
            result = producer.adopt_available_gap_ranges(self.store, ("RECENT",))
        self.assertEqual(result["published_components"], 0)
        self.assertEqual(result["skipped"], [{"symbols": ["RECENT"], "reason": "input_generation_changed"}])

    def test_changed_pricing_rejects_at_group_binding_without_price_reads(self):
        self.legacy_gap("RECENT")
        old = self.catalogue_groups("RECENT")["RECENT"]
        changed = [{**row, "o": 50, "h": 50, "l": 50, "c": 50, "vw": 50} for row in self.sparse]
        download_pricing(self.store, "RECENT", "2026-10-14", client=FakeClient(changed), refresh_all=True)
        with self.forbid_completed_work(), self.assertRaises(StandaloneReaderError):
            producer.adopt_available_gap_ranges(self.store, ("RECENT",))
        self.assertEqual(self.catalogue_groups("RECENT")["RECENT"], old)

    def test_interrupted_publication_preserves_checkpoint_and_retry_consumes_it(self):
        self.legacy_gap("RECENT")
        old = self.catalogue_groups("RECENT")["RECENT"]
        with (
            self.forbid_completed_work(),
            patch.object(storage, "_write_state", side_effect=OSError("before selector")),
            self.assertRaisesRegex(OSError, "before selector"),
        ):
            producer.adopt_available_gap_ranges(self.store, ("RECENT",))
        self.assertEqual(self.catalogue_groups("RECENT")["RECENT"], old)
        with self.forbid_completed_work():
            result = producer.adopt_available_gap_ranges(self.store, ("RECENT",))
        self.assertEqual(result["published_components"], 1)
        self.assertEqual(
            self.catalogue_groups("RECENT")["RECENT"]["history_validation"], old["history_validation"]
        )

    def test_postcommit_interruption_retries_without_reopening_completed_work(self):
        self.legacy_gap("RECENT")
        with (
            self.forbid_completed_work(),
            patch(
                "libs.alpaca_lineage_build.recovery_handoffs.serving_published",
                side_effect=OSError("after commit"),
            ),
            self.assertRaisesRegex(OSError, "after commit"),
        ):
            producer.adopt_available_gap_ranges(self.store, ("RECENT",))
        committed = self.catalogue_groups("RECENT")["RECENT"]
        self.assertEqual(committed["decisions"][0]["available_ranges_version"], 1)
        with (
            self.forbid_completed_work(),
            patch.object(storage, "read_groups", side_effect=AssertionError("reopened committed body")),
        ):
            retry = producer.adopt_available_gap_ranges(self.store, ("RECENT",))
        self.assertEqual(retry["published_components"], 0)

    def test_complete_selected_group_is_adopted_and_every_alias_retry_skips_bodies(self):
        self.legacy_gap("RECENT", "ALIAS")
        entries = lineage.read_index(self.root)["symbols"]
        sources = {name: entries[name]["source_sha256"] for name in ("RECENT", "ALIAS")}
        for symbol in sources:

            def connect(receipt, _, symbol=symbol):
                receipt["input_sources"] = sources
                receipt["dependencies"] = sorted(sources.keys() - {symbol})

            self.publish_change(connect, symbol)

        def legacy(group, *args, **kwargs):
            return policy.evaluate(group, *args, **kwargs, preserve_gap_ranges=False)

        with patch.object(producer, "evaluate", side_effect=legacy):
            self.assertTrue(producer.maintain(self.store)["complete"])
        old = self.catalogue_groups("ALIAS")["ALIAS"]
        with self.assertRaisesRegex(storage.CatalogueError, "complete serving group"):
            storage.controls(self.store, symbols=("RECENT",))
        with self.forbid_completed_work():
            result = producer.adopt_available_gap_ranges(self.store, ("RECENT",))
            self.assertEqual(result["published_components"], 1)
            self.assertEqual(len(result["changes"][0]["securities"]), 2)
            with patch.object(storage, "read_groups", side_effect=AssertionError("reopened alias body")):
                self.assertEqual(
                    producer.adopt_available_gap_ranges(self.store, ("ALIAS",))["published_components"], 0
                )
        new = self.catalogue_groups("ALIAS")["ALIAS"]
        self.assertEqual(new["history_validation"], old["history_validation"])
        selection = storage.controls(self.store)["groups"]["ALIAS"]
        self.assertEqual(selection["available_ranges_symbols"], ["ALIAS", "RECENT"])
        self.assertEqual((selection["online_identities"], selection["ineligible_identities"]), (2, 0))

    def test_selected_adoption_preserves_global_incompleteness(self):
        self.legacy_gap("RECENT")
        storage.initialize(self.store, rebuild=True)
        with self.forbid_completed_work():
            result = producer.adopt_available_gap_ranges(self.store, ("RECENT",))
        self.assertEqual(result["published_components"], 1)
        self.assertFalse(storage.controls(self.store, incomplete=True)["state"]["complete"])

    def test_distinct_ownership_price_and_present_row_limits_do_not_adopt(self):
        self.legacy_gap("RECENT")
        original = self.catalogue_groups("RECENT")["RECENT"]
        for kind in ("ownership", "price", "present", "missing_dates", "numerical_mapping"):
            previous = copy.deepcopy(original)
            decision = previous["decisions"][0]
            record = previous["history_validation"]["prefix_records"][0]
            if kind == "ownership":
                decision["publication_start_after_unresolved"] = self.gap
            elif kind == "price":
                decision["publication_start_after_price_basis"] = self.gap
            elif kind == "present":
                record["source_sessions_in_gaps"] = [self.gap]
            elif kind == "missing_dates":
                record.pop("session_dates", None)
            else:
                record["dated_price_token"] = "accepted-numerical-mapping"
            with self.subTest(kind=kind):
                self.assertEqual(policy.adoptable_available_records(previous), {})

    def test_new_public_gap_projection_rejects_ambiguous_or_false_holes(self):
        self.legacy_gap("RECENT")
        producer.adopt_available_gap_ranges(self.store, ("RECENT",))
        original = self.catalogue_groups("RECENT")["RECENT"]["securities"][0]
        for kind in ("duplicate", "outside", "explained", "covered"):
            record = copy.deepcopy(original)
            if kind == "duplicate":
                record["coverage"]["unresolved_missing_sessions"] *= 2
            elif kind == "outside":
                record["coverage"]["unresolved_missing_sessions"] = [record["first_session"]]
            elif kind == "explained":
                record["coverage"]["explained_missing_sessions"] = [self.gap]
            else:
                record["ticker_ranges"][0]["last_session"] = self.gap
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                storage._validate_public_record(record)


class AvailableRangesAbsenceReuseTests(NativeCase):
    append = incremental.IncrementalServingTests.append
    connect_group = incremental.IncrementalServingTests.connect_group

    def test_selected_adoption_lends_completed_peer_gap_absence_without_rederiving(self):
        self.gap = self.bars[-2]["t"][:10]
        self.sparse = [bar for bar in self.bars if bar["t"][:10] != self.gap]
        self.add_symbol("GAP", self.sparse)
        self.add_symbol("PEER", self.bars)
        self.connect_group("GAP", "PEER")
        self.split_missing_boundary()

        def legacy(group, *args, **kwargs):
            return policy.evaluate(group, *args, **kwargs, preserve_gap_ranges=False)

        with patch.object(producer, "evaluate", side_effect=legacy):
            data = self.bootstrap()
        (security,) = data.search_securities("GAP company")
        old = self.catalogue_groups("GAP")["GAP"]
        validation = old["history_validation"]
        record = next(item for item in validation["prefix_records"] if item["public_id"] == security.public_id)
        result = {
            "group": "GAP",
            "public_id": security.public_id,
            "decision_generation": old["decision_generation"],
            "missing_sessions": [self.gap],
            "source_sessions_in_gaps": record["source_sessions_in_gaps"],
            "all_view_contributor_absence": sorted(
                gap_absence.absent_sessions(validation, validation["identities"][security.public_id], {self.gap})
            ),
        }
        self.assertEqual(result["all_view_contributor_absence"], [self.gap])
        with (
            AvailableRangesAdoptionTests.forbid_completed_work(self),
            patch.object(
                gap_absence, "absent_sessions", side_effect=AssertionError("accepted absence repeated")
            ),
        ):
            completed = gap_absence.accept_completed_result(self.store, "GAP", old, result)
            adopted = producer.adopt_available_gap_ranges(
                self.store, ["GAP"], completed_absences={"GAP": {security.public_id: completed}}
            )
            with patch.object(storage, "read_groups", side_effect=AssertionError("accepted body reread")):
                retry = producer.adopt_available_gap_ranges(
                    self.store, ["GAP"], completed_absences={"GAP": {security.public_id: completed}}
                )
        self.assertEqual(adopted["published_components"], 1)
        self.assertEqual(retry["published_components"], 0)
        current = DataLibrary(store=self.store).get_security(security.public_id)
        self.assertEqual(current.stored_session_count, len(self.sparse))
        self.assertEqual([day.isoformat() for day in current.unresolved_missing_sessions], [self.gap])

    def split_missing_boundary(self):
        def split(_, boundaries):
            for boundary in boundaries.values():
                for view in boundary["adjustments"]:
                    for offset, segment in enumerate(view["segments"]):
                        if not segment["from"] < self.gap < segment["to"]:
                            continue
                        self.gap_identity = copy.deepcopy(segment["security_identity"])
                        before = [row for row in self.sparse if row["t"][:10] < self.gap]
                        early = {
                            **segment,
                            "row_end": segment["row_start"] + len(before) - 1,
                            "row_count": len(before),
                            "last_timestamp": before[-1]["t"],
                            "to": before[-1]["t"][:10],
                        }
                        late = {
                            **segment,
                            "row_start": early["row_end"] + 1,
                            "row_count": segment["row_count"] - len(before),
                            "first_timestamp": self.sparse[-1]["t"],
                            "from": self.sparse[-1]["t"][:10],
                        }
                        view["segments"][offset : offset + 1] = [early, late]
                        break

        self.publish_change(split, "GAP")

    def peer_gap(self, *, earlier_peer=False):
        self.gap = self.bars[-2]["t"][:10]
        self.sparse = [bar for bar in self.bars if bar["t"][:10] != self.gap]
        self.add_symbol("GAP", self.sparse)
        self.add_symbol("PEER", valid_bars("2026-09-30", "2026-10-14") if earlier_peer else self.bars)
        self.connect_group("GAP", "PEER")
        self.split_missing_boundary()
        with patch.object(gap_absence, "absent_sessions", wraps=gap_absence.absent_sessions) as derive:
            data = self.bootstrap()
        self.assertEqual(derive.call_count, 1)
        (security,) = data.search_securities("GAP company")
        self.public_id = security.public_id
        self.assertEqual([day.isoformat() for day in security.unresolved_missing_sessions], [self.gap])

    def test_append_carries_contributor_absence_despite_independent_peer_rows(self):
        self.peer_gap()
        for symbol in ("GAP", "PEER"):
            self.append(symbol, "2026-10-15", valid_bars("2026-10-14", "2026-10-15"), lineage=False)
        result = run_lineage(
            self.store,
            ["GAP", "PEER"],
            identity_client=IdentityClient({name: asset(name) for name in ("GAP", "PEER")}),
        )
        self.assertEqual(result["failed"], 0, result)
        self.connect_group("GAP", "PEER")
        with (
            patch.object(gap_absence, "absent_sessions", side_effect=AssertionError("reproved absence")),
            patch.object(gaps, "applicable_dates", wraps=gaps.applicable_dates) as applicability,
            patch.object(
                GroupSnapshot, "_selected_gap_presence", side_effect=AssertionError("reread accepted gaps")
            ),
        ):
            result = producer.maintain(self.store)
        self.assertTrue(result["complete"], result)
        self.assertEqual(result["full_history_evaluations"], 0)
        self.assertEqual(applicability.call_count, 2)
        current = self.catalogue_groups("GAP")["GAP"]
        decision = next(item for item in current["decisions"] if item["public_id"] == self.public_id)
        self.assertEqual(decision["absent_missing_sessions"], [self.gap])
        self.assertEqual(decision["unresolved_missing_sessions"], [self.gap])

    def test_replaced_contributor_requires_new_absence_decision(self):
        self.peer_gap()
        changed = [{**row, "o": 50, "h": 50, "l": 50, "c": 50, "vw": 50} for row in self.sparse]
        download_pricing(self.store, "GAP", "2026-10-14", client=FakeClient(changed), refresh_all=True)
        result = run_lineage(self.store, ["GAP"], identity_client=IdentityClient({"GAP": asset("GAP")}))
        self.assertEqual(result["failed"], 0, result)
        self.connect_group("GAP", "PEER")
        self.split_missing_boundary()
        with patch.object(gap_absence, "absent_sessions", wraps=gap_absence.absent_sessions) as derive:
            result = producer.maintain(self.store)
        self.assertTrue(result["complete"], result)
        self.assertEqual(result["full_history_evaluations"], 1)
        self.assertEqual(derive.call_count, 1)
        self.assertEqual(derive.call_args.args[2], {self.gap})

    def test_adjusted_only_gap_row_revokes_completed_absence(self):
        self.peer_gap()
        sparse, complete = self.sparse, self.bars

        class AdjustedFill(FakeClient):
            def fetch(self, symbol, adjustment, *args, **kwargs):
                self.bars = sparse if adjustment == "raw" else complete
                return super().fetch(symbol, adjustment, *args, **kwargs)

        download_pricing(self.store, "GAP", "2026-10-14", client=AdjustedFill(complete), refresh_all=True)
        result = run_lineage(self.store, ["GAP"], identity_client=IdentityClient({"GAP": asset("GAP")}))
        self.assertEqual(result["failed"], 0, result)
        self.connect_group("GAP", "PEER")
        with patch.object(gap_absence, "absent_sessions", wraps=gap_absence.absent_sessions) as derive:
            result = producer.maintain(self.store)
        self.assertTrue(result["complete"], result)
        self.assertEqual(result["full_history_evaluations"], 1)
        self.assertEqual(derive.call_count, 1)
        current = self.catalogue_groups("GAP")["GAP"]
        decision = next(item for item in current["decisions"] if item["public_id"] == self.public_id)
        self.assertFalse(decision["eligible"])
        self.assertIn("incompatible_sessions", decision["reasons"])
        self.assertNotIn("absent_missing_sessions", decision)
        self.assertNotIn(self.public_id, {item["public_id"] for item in current["securities"]})

    def test_new_contributor_without_pricing_change_cannot_borrow_old_absence(self):
        self.peer_gap(earlier_peer=True)
        previous = self.catalogue_groups("GAP")["GAP"]

        def add_contributor(_, boundaries):
            for boundary in boundaries.values():
                for view in boundary["adjustments"]:
                    for segment in view["segments"]:
                        if segment["to"] == "2026-09-30":
                            segment["security_identity"] = self.gap_identity
                            segment["historical_symbol"] = "GAP"
                            segment["observation_tickers"] = ["GAP"]

        self.publish_change(add_contributor, "PEER")
        with (
            patch.object(gap_absence, "absent_sessions", wraps=gap_absence.absent_sessions) as derive,
            patch.object(gaps, "applicable_dates", side_effect=AssertionError("unchanged source ancestry")),
            patch.object(GroupSnapshot, "_selected_gap_presence", side_effect=AssertionError("gap reread")),
        ):
            result = producer.maintain(self.store)
        self.assertTrue(result["complete"], result)
        self.assertEqual(derive.call_count, 1)
        self.assertEqual(derive.call_args.args[1]["raw"]["sources"], ["GAP", "PEER"])
        current = self.catalogue_groups("GAP")["GAP"]
        self.assertEqual(current["references"]["pricing"], previous["references"]["pricing"])
        decision = next(item for item in current["decisions"] if item["public_id"] == self.public_id)
        self.assertNotIn("absent_missing_sessions", decision)
        self.assertNotIn("available_ranges_version", decision)

"""Corrected ownership keeps the exact accepted numerical suffix closed."""

from contextlib import ExitStack
from copy import deepcopy
from unittest.mock import patch

from test_alpaca_end_of_day_api import NativeCase
from test_alpaca_serving_incremental import IncrementalServingTests

from alpaca_end_of_day import DataLibrary, _standalone_group, standalone
from libs.alpaca_lineage_build.recovery_handoffs import operation, remember
from libs.alpaca_serving_catalogue import gap_absence, policy, producer, retained_suffix


class RetainedServingSuffixTests(NativeCase):
    def test_narrowing_consumes_existing_operation_absence_without_reproof(self):
        gap = self.bars[5]["t"][:10]
        self.bars = self.bars[:5] + self.bars[6:]
        self.add_symbol("SUFFIX", self.bars)
        IncrementalServingTests.connect_group(self, "SUFFIX", "TEST")

        def split(_, boundaries):
            for boundary in boundaries.values():
                for view in boundary["adjustments"]:
                    if not view["segments"]:
                        continue
                    original = view["segments"][0]
                    early = {
                        **original,
                        "row_end": 5,
                        "row_count": 5,
                        "to": self.bars[4]["t"][:10],
                        "last_timestamp": self.bars[4]["t"],
                    }
                    late = {
                        **original,
                        "row_start": 6,
                        "row_count": original["row_count"] - 5,
                        "from": self.bars[5]["t"][:10],
                        "first_timestamp": self.bars[5]["t"],
                    }
                    view["segments"] = [early, late]

        self.publish_change(split, "SUFFIX")

        def legacy(group, *args, **kwargs):
            return policy.evaluate(group, *args, **kwargs, preserve_gap_ranges=False)

        with patch.object(producer, "evaluate", side_effect=legacy):
            data = self.bootstrap()
        public_id = data.search_securities("SUFFIX company")[0].public_id
        old = self.catalogue_groups("SUFFIX")["SUFFIX"]
        validation = old["history_validation"]
        record = next(item for item in validation["prefix_records"] if item["public_id"] == public_id)
        absent = gap_absence.absent_sessions(validation, validation["identities"][public_id], {gap})
        self.assertEqual(absent, {gap})
        completed = gap_absence.accept_completed_result(
            self.store,
            "SUFFIX",
            old,
            {
                "group": "SUFFIX",
                "public_id": public_id,
                "decision_generation": old["decision_generation"],
                "missing_sessions": [gap],
                "source_sessions_in_gaps": record["source_sessions_in_gaps"],
                "all_view_contributor_absence": sorted(absent),
            },
        )
        self.narrow(symbol="SUFFIX")
        with (
            operation(self.store),
            self.no_history_checks(),
            patch.object(
                gap_absence, "absent_sessions", side_effect=AssertionError("completed absence repeated")
            ),
        ):
            remember(self.store, "serving_absence", (old["decision_generation"], public_id), completed)
            result = producer.maintain(self.store)
        self.assertTrue(result["complete"], result)
        self.assertEqual(result["checked_bars"], 0)
        security = DataLibrary(store=self.store).get_security(public_id)
        self.assertEqual(security.stored_session_count, len(self.bars) - 2)
        self.assertEqual([day.isoformat() for day in security.unresolved_missing_sessions], [gap])

    def narrow(self, *, reason="earlier_traded_episode_owner_not_established", remove=2, symbol="TEST"):
        def change(_, boundaries):
            for boundary in boundaries.values():
                for view in boundary["adjustments"]:
                    if not view["segments"]:
                        continue
                    original = view["segments"][0]
                    lost, retained = deepcopy(original), deepcopy(original)
                    lost.update(
                        branch="uncorrelated",
                        row_end=remove,
                        row_count=remove,
                        to=self.bars[remove - 1]["t"][:10],
                        last_timestamp=self.bars[remove - 1]["t"],
                        reason_codes=[reason],
                        candidate_securities=[],
                    )
                    lost.pop("security_identity", None)
                    retained.update(
                        row_start=remove + 1,
                        row_count=original["row_count"] - remove,
                        first_timestamp=self.bars[remove]["t"],
                        **{"from": self.bars[remove]["t"][:10]},
                    )
                    view["segments"] = [lost, retained, *view["segments"][1:]]

        self.publish_change(change, symbol)

    def no_history_checks(self):
        stack = ExitStack()
        for target, name in (
            (standalone, "_rows"),
            (_standalone_group, "_rows"),
            (policy, "_bar_reasons"),
        ):
            stack.enter_context(
                patch.object(target, name, side_effect=AssertionError("accepted history reopened"))
            )
        return stack

    def test_corrected_owner_keeps_exact_suffix_without_price_or_calendar_recheck(self):
        data = self.bootstrap()
        public_id = data.list_securities()[0].public_id
        original = self.catalogue_groups("TEST")["TEST"]
        self.narrow()
        with (
            self.no_history_checks(),
            patch.object(
                policy,
                "expected_market_session_coverage",
                side_effect=AssertionError("accepted calendar recalculated"),
            ),
        ):
            result = producer.maintain(self.store)
        self.assertTrue(result["complete"], result)
        self.assertEqual(
            (result["reused_history_prefixes"], result["full_history_evaluations"], result["checked_bars"]),
            (1, 0, 0),
        )
        current = self.catalogue_groups("TEST")["TEST"]
        self.assertEqual(current["references"]["pricing"], original["references"]["pricing"])
        security = DataLibrary(store=self.store).get_security(public_id)
        self.assertEqual(security.first_session.isoformat(), self.bars[2]["t"][:10])
        self.assertEqual(security.stored_session_count, len(self.bars) - 2)
        with (
            self.no_history_checks(),
            patch.object(producer, "evaluate", side_effect=AssertionError("completed suffix replayed")),
        ):
            self.assertEqual(producer.maintain(self.store)["published_components"], 0)

    def test_unexplained_mapped_history_loss_still_requires_owning_recovery(self):
        self.bootstrap()
        self.narrow(reason="outside_supported_name_change_history")
        with (
            self.no_history_checks(),
            patch.object(retained_suffix, "select", side_effect=AssertionError("overrode ownership guard")),
        ):
            result = producer.maintain(self.store)
        self.assertTrue(result["complete"], result)
        current = self.catalogue_groups("TEST")["TEST"]
        self.assertFalse(current["securities"])
        self.assertEqual(current["offline_ownership"]["reason"], "accepted_ownership_recovery_required")

    def test_retained_suffix_keeps_its_explicit_hole_and_actual_count(self):
        gap = self.bars[5]["t"][:10]
        self.bars = self.bars[:5] + self.bars[6:]
        self.add_symbol("SUFFIX", self.bars)
        data = self.bootstrap()
        public_id = data.search_securities("SUFFIX company")[0].public_id
        self.narrow(symbol="SUFFIX")
        with self.no_history_checks():
            result = producer.maintain(self.store)
        self.assertTrue(result["complete"], result)
        self.assertEqual(result["checked_bars"], 0)
        data = DataLibrary(store=self.store)
        security = data.get_security(public_id)
        self.assertEqual(security.stored_session_count, len(self.bars) - 2)
        self.assertEqual([day.isoformat() for day in security.unresolved_missing_sessions], [gap])
        self.assertEqual(data.resolve_ticker("SUFFIX", on=gap), ())

    def test_changed_source_or_unaligned_view_is_not_an_accepted_suffix(self):
        self.bootstrap()
        previous = self.catalogue_groups("TEST")["TEST"]
        old = previous["history_validation"]["inputs"]
        offsets = {}
        for kind in ("generation", "view", "missing_dates"):
            selected = deepcopy(old)
            for mode, view in selected["TEST"]["views"].items():
                owner = view["ownership"][0]["owner"]
                cut = 1 if kind == "view" and mode == "all" else 2
                view["ownership"] = [
                    {"rows": cut, "owner": [None, None]},
                    {"rows": view["rows"] - cut, "owner": owner},
                ]
            if kind == "generation":
                selected["TEST"]["pricing_generation"] = "changed"
            with self.subTest(kind=kind), self.no_history_checks():
                if kind == "missing_dates":
                    incomplete = deepcopy(previous)
                    incomplete["history_validation"]["prefix_records"][0].pop("session_dates")
                    with self.assertRaisesRegex(ValueError, "owning recovery"):
                        retained_suffix.select(None, [incomplete], selected, offsets, set())
                else:
                    self.assertEqual(retained_suffix.select(None, [previous], selected, offsets, set()), {})

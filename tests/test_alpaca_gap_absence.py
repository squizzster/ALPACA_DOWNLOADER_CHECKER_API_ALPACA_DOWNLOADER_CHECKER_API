"""Completed dated choices distinguish peer rows from a missing contributor."""

import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from libs.alpaca_lineage_build.recovery_handoffs import operation, remember
from libs.alpaca_pricing_download.contract import ADJUSTMENTS
from libs.alpaca_serving_catalogue import gap_absence
from libs.alpaca_serving_catalogue.contract import CatalogueError
from libs.alpaca_serving_catalogue.gap_absence import absent_sessions

DAY = "2026-11-25"


def run(first, last, *, owner="target", state="selected"):
    return {"from": first, "to": last, "owner": owner, "state": state}


def fixture():
    partitions = [{"rows": 2, "runs": [run("2026-11-24", "2026-11-24"), run("2026-11-27", "2026-11-27")]}]
    choice = {"partitions": partitions, "views": dict.fromkeys(ADJUSTMENTS, 0)}
    source = {
        "pricing_generation": "selected-source",
        "projection": {
            "anchor_month": "2026-11",
            "assignment_handoffs": {"current_month": {"observation_choices": choice}},
        },
    }
    validation = {
        "inputs": {"COMMON": {"pricing_generation": "selected-source"}},
        "observation_choice_handoffs": {"version": 1, "sources": {"COMMON": source}},
    }
    coverage = {mode: {"version": 2, "sources": ["COMMON"]} for mode in ADJUSTMENTS}
    return validation, coverage, choice


class GapAbsenceTests(unittest.TestCase):
    def test_operation_carries_absence_to_accepted_suffix_and_rejects_changed_inputs(self):
        previous, result = self.completed_fixture()
        store = Path("/data/alpaca/example")
        completed = gap_absence.accept_completed_result(store, "COMMON", previous, result)
        coverage = previous["history_validation"]["identities"]["target"]
        inputs = previous["history_validation"]["inputs"]
        with (
            operation(store),
            patch.object(
                gap_absence, "absent_sessions", side_effect=AssertionError("accepted absence repeated")
            ),
        ):
            remember(store, "serving_absence", (previous["decision_generation"], "target"), completed)
            self.assertEqual(
                gap_absence.narrowed_operation_result(store, previous, "target", coverage, inputs, {DAY}), {DAY}
            )
            changed = deepcopy(inputs)
            changed["COMMON"]["pricing_generation"] = "changed"
            with self.assertRaises(CatalogueError):
                gap_absence.narrowed_operation_result(store, previous, "target", coverage, changed, {DAY})
            changed_coverage = deepcopy(coverage)
            changed_coverage["all"]["sources"].append("PEER")
            with self.assertRaises(CatalogueError):
                gap_absence.narrowed_operation_result(store, previous, "target", changed_coverage, inputs, {DAY})

    def completed_fixture(self):
        validation, coverage, _ = fixture()
        validation.update(
            identities={"target": coverage},
            prefix_records=[
                {"public_id": "target", "missing_sessions": [DAY], "source_sessions_in_gaps": [DAY]}
            ],
        )
        previous = {
            "decision_generation": "decision",
            "references": {"lineage": {"COMMON": "receipt"}, "pricing": {"COMMON": "selected-source"}},
            "history_validation": validation,
            "decisions": [{"public_id": "target", "explained_missing_sessions": []}],
        }
        result = {
            "group": "COMMON",
            "public_id": "target",
            "decision_generation": "decision",
            "missing_sessions": [DAY],
            "source_sessions_in_gaps": [DAY],
            "all_view_contributor_absence": sorted(absent_sessions(validation, coverage, {DAY})),
        }
        return previous, result

    def test_completed_result_is_carried_verbatim_without_source_work(self):
        previous, result = self.completed_fixture()
        with (
            patch.object(Path, "open", side_effect=AssertionError("storage read")),
            patch.object(gap_absence, "absent_sessions", side_effect=AssertionError("absence replay")),
        ):
            for answer in ([DAY], []):
                completed = gap_absence.accept_completed_result(
                    "/data/alpaca/example",
                    "COMMON",
                    previous,
                    {**result, "all_view_contributor_absence": answer},
                )
                selected = gap_absence.selected_result(
                    completed,
                    store="/data/alpaca/example",
                    group_key="COMMON",
                    previous=previous,
                    public_id="target",
                    missing={DAY},
                )
                self.assertEqual(selected, frozenset(answer))
                self.assertIs(selected, completed.absent_sessions)

    def test_completed_result_rejects_changed_binding_without_recalculation(self):
        previous, result = self.completed_fixture()
        completed = gap_absence.accept_completed_result("/data/alpaca/example", "COMMON", previous, result)
        for change in (
            "store",
            "group",
            "decision",
            "source",
            "receipt",
            "identity",
            "contributors",
            "dates",
            "untyped",
        ):
            current = deepcopy(previous)
            kwargs = {
                "store": "/data/alpaca/example",
                "group_key": "COMMON",
                "previous": current,
                "public_id": "target",
                "missing": {DAY},
            }
            if change == "store":
                kwargs["store"] = "/data/alpaca/another"
            elif change == "group":
                kwargs["group_key"] = "OTHER"
            elif change == "decision":
                current["decision_generation"] = "changed"
            elif change in ("source", "receipt"):
                kind = "pricing" if change == "source" else "lineage"
                current["references"][kind]["COMMON"] = "changed"
            elif change == "identity":
                kwargs["public_id"] = "other"
            elif change == "contributors":
                current["history_validation"]["identities"]["target"]["all"]["sources"].append("PEER")
            elif change == "dates":
                kwargs["missing"] = {"2026-11-24"}
            with (
                self.subTest(change=change),
                patch.object(gap_absence, "absent_sessions", side_effect=AssertionError("absence replay")),
                self.assertRaises(CatalogueError),
            ):
                gap_absence.selected_result(result if change == "untyped" else completed, **kwargs)
        for field, value in (
            ("decision_generation", "other"),
            ("all_view_contributor_absence", ["2026-11-24"]),
            ("source_sessions_in_gaps", []),
        ):
            with self.subTest(field=field), self.assertRaises(CatalogueError):
                gap_absence.accept_completed_result(
                    "/data/alpaca/example", "COMMON", previous, {**result, field: value}
                )

    def test_distinct_peer_presence_does_not_reopen_contributor_or_calendar(self):
        validation, coverage, _ = fixture()
        peer = deepcopy(validation["observation_choice_handoffs"]["sources"]["COMMON"])
        peer["projection"]["assignment_handoffs"]["current_month"]["observation_choices"]["partitions"][0] = {
            "rows": 1,
            "runs": [run(DAY, DAY, owner="distinct-warrant")],
        }
        validation["inputs"]["WARRANT"] = {"pricing_generation": "selected-source"}
        validation["observation_choice_handoffs"]["sources"]["WARRANT"] = peer
        with patch.object(Path, "open", side_effect=AssertionError("storage read")):
            self.assertEqual(absent_sessions(validation, coverage, {DAY}), {DAY})

    def test_adjusted_only_unassigned_row_blocks_absence(self):
        validation, coverage, choice = fixture()
        choice["partitions"].append({"rows": 1, "runs": [run(DAY, DAY, owner=None, state="unassigned")]})
        choice["views"]["all"] = 1
        self.assertEqual(absent_sessions(validation, coverage, {DAY}), set())

    def test_overlapping_unknown_run_and_missing_bounds_are_inconclusive(self):
        for additional in (
            run("2026-11-24", "2026-11-27", owner=None),
            {"from": "2026-11-27"},
            run("", ""),
        ):
            with self.subTest(additional=additional):
                validation, coverage, choice = fixture()
                choice["partitions"][0]["runs"].append(additional)
                self.assertEqual(absent_sessions(validation, coverage, {DAY}), set())

    def test_changed_source_generation_and_unrepresented_views_or_month_fail_closed(self):
        for mutate in (
            lambda v, c: v["inputs"]["COMMON"].update(pricing_generation="changed"),
            lambda v, c: c["views"].pop("all"),
            lambda v, c: c["views"].update(all=3),
            lambda v, c: v["observation_choice_handoffs"]["sources"]["COMMON"]["projection"].update(
                anchor_month="2026-10"
            ),
            lambda v, c: c["partitions"][0].update(runs=[]),
        ):
            validation, coverage, choice = fixture()
            mutate(validation, choice)
            self.assertEqual(absent_sessions(validation, coverage, {DAY}), set())

    def test_every_contributor_matters_and_only_proven_subset_is_returned(self):
        validation, coverage, choice = fixture()
        self.assertEqual(absent_sessions(validation, coverage, {DAY, "2026-11-24", "2026-10-30"}), {DAY})
        for mode in ADJUSTMENTS:
            coverage[mode]["sources"].append("MISSING")
        self.assertEqual(absent_sessions(validation, coverage, {DAY}), set())
        validation["inputs"]["MISSING"] = {"pricing_generation": "selected-source"}
        other = deepcopy(validation["observation_choice_handoffs"]["sources"]["COMMON"])
        other["projection"]["assignment_handoffs"]["current_month"]["observation_choices"]["partitions"][0] = {
            "rows": 0,
            "runs": [],
        }
        validation["observation_choice_handoffs"]["sources"]["MISSING"] = other
        self.assertEqual(absent_sessions(validation, coverage, {DAY}), {DAY})

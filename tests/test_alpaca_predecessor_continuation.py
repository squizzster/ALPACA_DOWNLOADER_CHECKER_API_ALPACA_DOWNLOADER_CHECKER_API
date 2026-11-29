"""A lone current endpoint cannot stand in for completed full-source research."""

import copy
import unittest
from unittest.mock import patch

from libs.alpaca_lineage_debug import predecessor_continuation as continuation


class PredecessorContinuationTests(unittest.TestCase):
    def fixture(self):
        baseline = {
            "receipt_generations": {"NEW": "receipt"},
            "pricing_generations": {"NEW": "prices"},
            "unavailable_pricing": [],
        }
        group = {
            "group": ["NEW"],
            "mode": "paired_same_inputs",
            "published_to_control": {"parity": True},
            "baseline": baseline,
        }
        report = {
            "groups": [group],
            "status": "complete",
            "execution_complete": True,
            "mode": "paired_same_inputs",
            "store": "/data/alpaca/example",
            "scope": {"selection": "selected_complete_groups", "selector": {"revision": 1}},
        }
        metadata = {
            "group": ["NEW"],
            "store": report["store"],
            "selector": report["scope"]["selector"],
            "receipt_generations": baseline["receipt_generations"],
            "receipts": {
                "NEW": {
                    "current_source_ownership": {"version": 5},
                    "input_sources": {"NEW": "prices"},
                    "uuid_lineage_edges": [],
                }
            },
        }
        return metadata, report

    def test_full_completed_control_is_transferred_without_control_or_numeric_replay(self):
        metadata, report = self.fixture()
        raw = object()
        with (
            patch.object(continuation, "accept_report") as acceptance,
            patch.object(continuation, "_evaluate_selected", return_value="new-only") as inference,
        ):
            result = continuation.evaluate(metadata, report, "NEW", raw)
        self.assertEqual("new-only", result)
        acceptance.assert_called_once_with(report, "run", allow_previous=True)
        self.assertIs(raw, inference.call_args.args[3])
        self.assertIs(metadata["receipts"]["NEW"], inference.call_args.args[5])

    def test_endpoint_proof_with_tail_unassessed_or_changed_scope_is_rejected(self):
        for change in (
            lambda metadata, report: report["scope"].update(selection="selected_tail"),
            lambda metadata, report: report.update(execution_complete=False),
            lambda metadata, report: report["groups"][0]["published_to_control"].update(parity=False),
            lambda metadata, report: metadata.update(selector={"revision": 2}),
            lambda metadata, report: metadata["receipts"]["NEW"]["current_source_ownership"].update(version=2),
            lambda metadata, report: report["groups"][0]["baseline"]["pricing_generations"].update(
                PEER="unselected"
            ),
        ):
            metadata, report = self.fixture()
            # Separate aliases to represent an actually different accepted scope.
            metadata = copy.deepcopy(metadata)
            change(metadata, report)
            with (
                patch.object(continuation, "accept_report"),
                patch.object(
                    continuation, "_evaluate_selected", side_effect=AssertionError("inapplicable control reused")
                ),
            ):
                with self.assertRaises(ValueError):
                    continuation.evaluate(metadata, report, "NEW", [])


if __name__ == "__main__":
    unittest.main()

"""Completed additions assemble output without replaying accepted producers."""

import copy
import unittest
from pathlib import Path
from unittest.mock import patch

from libs.alpaca_lineage_build import assignment_handoff
from libs.alpaca_lineage_build.completed_row_projection import _compose_source, compose_predecessor
from libs.alpaca_lineage_build.contract import LineageError, document_digest
from libs.alpaca_lineage_build.correlation_policy import load_authorized_policy
from libs.alpaca_lineage_debug import predecessor_continuation
from libs.alpaca_pricing_download.contract import ADJUSTMENTS


class CompletedRowProjectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.policy = load_authorized_policy()

    def case(self):
        rows = [(day + "T04:00:00Z",) for day in ("2024-06-12", "2024-06-13", "2024-06-14")]
        identity = {
            "security_id": "id",
            "member_alpaca_asset_ids": ["old", "new"],
            "member_tickers": ["NEW"],
            "basis": "accepted",
        }
        unassigned = {
            "row_start": 1,
            "row_end": 2,
            "row_count": 2,
            "from": "2024-06-12",
            "to": "2024-06-13",
            "first_timestamp": rows[0][0],
            "last_timestamp": rows[1][0],
            "branch": "uncorrelated",
            "reason_codes": ["ambiguous_security_identity_candidates"],
            "correlation_rule": {"name": "old", "order": 15},
        }
        semantic = {
            "branch": "correlated",
            "historical_symbol": "NEW",
            "canonical_security": {"alpaca_asset_id": "old", "cusip": "oldCUSIP", "security_id": "id"},
            "security_identity": identity,
        }
        observation = {"observation_selection": "selected", "observation_tickers": ["NEW"]}
        assigned = {
            **unassigned,
            **semantic,
            **observation,
            "row_start": 3,
            "row_end": 3,
            "row_count": 1,
            "from": "2024-06-14",
            "to": "2024-06-14",
            "first_timestamp": rows[2][0],
            "last_timestamp": rows[2][0],
        }
        boundaries, refs, handoffs = {}, {}, {}
        for kind in ("completed_years", "current_year", "current_month"):
            segments = [unassigned, assigned] if kind == "current_month" else []
            document = {
                "schema_version": 1,
                "boundary": "alpaca_lineage_" + kind,
                "symbol": "NEW",
                "anchor_month": "2024-06",
                "adjustments": [
                    {"adjustment": mode, "rows": 3 if segments else 0, "segments": segments}
                    for mode in ADJUSTMENTS
                ],
            }
            generation = document_digest(document)
            boundaries[kind] = document
            refs[kind] = {"manifest": kind + ".json", "sha256": generation}
            handoffs[kind] = assignment_handoff.produce(document, generation)
        receipt = {
            "symbol": "NEW",
            "source_sha256": "prices",
            "input_sources": {"NEW": "prices"},
            "identity_memberships": [identity],
            "boundaries": refs,
            "assignment_handoffs": handoffs,
            "correlated_rows": 8,
            "unresolved_rows": 16,
            "source_rows": 24,
            "versions": {"correlation": 107, "lineage": 37},
            "correlation_policy": {"semantic_sha256": "old-policy"},
            "current_source_ownership": {"version": 5, "first": "2024-06-14"},
        }
        addition = {
            "sessions": ["2024-06-13"],
            "semantic": semantic,
            "observation": observation,
            "rule": "bounded_explicit_split_predecessor",
            "producer": {"kind": "completed_predecessor_interval", "original_policy": "candidate"},
        }
        selected = {"receipt_generation": "receipt", "pricing_generation": "prices"}
        return receipt, boundaries, rows, addition, selected

    def test_only_new_boundary_is_produced_existing_rows_and_proof_are_identical(self):
        receipt, boundaries, rows, addition, selected = self.case()
        original = copy.deepcopy(receipt)
        assigned = boundaries["current_month"]["adjustments"][0]["segments"][1]
        with (
            patch.object(Path, "open", side_effect=AssertionError("storage read")),
            patch.object(assignment_handoff, "produce", wraps=assignment_handoff.produce) as producer,
        ):
            output = _compose_source(
                receipt, boundaries, rows, [addition], selected=selected, expected=selected, policy=self.policy
            )
        self.assertEqual(1, producer.call_count)
        self.assertEqual(receipt, original)
        self.assertEqual(16, output["receipt"]["correlated_rows"])
        self.assertEqual(8, output["receipt"]["unresolved_rows"])
        self.assertEqual(receipt["current_source_ownership"], output["receipt"]["current_source_ownership"])
        self.assertIs(boundaries["completed_years"], output["boundaries"]["completed_years"])
        segments = output["boundaries"]["current_month"]["adjustments"][0]["segments"]
        self.assertIs(assigned, segments[-1])
        self.assertEqual("uncorrelated", segments[0]["branch"])
        self.assertNotIn("reason_codes", segments[1])
        self.assertEqual(addition["producer"], segments[1]["completed_decision_provenance"])

    def test_overlap_changed_generation_and_assigned_owner_reject(self):
        for mode in ("overlap", "generation", "assigned", "membership"):
            receipt, boundaries, rows, addition, selected = self.case()
            expected, additions = dict(selected), [addition]
            if mode == "overlap":
                additions.append(copy.deepcopy(addition))
            elif mode == "generation":
                expected["pricing_generation"] = "different"
            elif mode == "assigned":
                addition["sessions"] = ["2024-06-14"]
            else:
                addition["semantic"]["security_identity"] = {"security_id": "another"}
            with self.assertRaises(LineageError):
                _compose_source(
                    receipt,
                    boundaries,
                    rows,
                    additions,
                    selected=selected,
                    expected=expected,
                    policy=self.policy,
                )

    def test_untyped_manual_additions_and_completed_carry_are_rejected(self):
        receipt, boundaries, rows, addition, selected = self.case()
        with self.assertRaises(LineageError):
            compose_predecessor(addition, rows, policy=self.policy)
        boundaries["current_month"]["adjustments"][0]["segments"][0]["reason_codes"] = [
            "terminal_nontrading_carry_forward"
        ]
        with self.assertRaises(LineageError):
            _compose_source(
                receipt, boundaries, rows, [addition], selected=selected, expected=selected, policy=self.policy
            )

    def test_legacy_full_predecessor_adapter_preserves_completed_dispositions(self):
        receipt, boundaries, rows, addition, selected = self.case()
        baseline = {"receipt_generations": {"NEW": "receipt"}, "pricing_generations": {"NEW": "prices"}}
        metadata = {
            "group": ["NEW"],
            "store": "/data/alpaca/example",
            "selector": {"revision": 1},
            "receipt_generations": baseline["receipt_generations"],
            "receipts": {"NEW": receipt},
            "boundaries": {"NEW": boundaries},
        }
        control = {
            "mode": "paired_same_inputs",
            "execution_complete": True,
            "status": "complete",
            "store": metadata["store"],
            "scope": {"selection": "selected_complete_groups", "selector": metadata["selector"]},
            "control_policy": {"semantic_sha256": "control"},
            "groups": [
                {
                    "group": ["NEW"],
                    "mode": "paired_same_inputs",
                    "baseline": baseline,
                    "published_to_control": {"parity": True},
                }
            ],
        }
        decision = {
            "mode": "new_predecessor_rows_from_completed_control",
            "symbol": "NEW",
            "group": ["NEW"],
            "control_kind": "accepted_publication_no_replay",
            "control_policy": control["control_policy"],
            "rule": addition["rule"],
            "baseline": baseline,
            "interval": {"start_date_inclusive": "2024-06-12", "end_date_exclusive": "2024-06-14"},
            "canonical_security": addition["semantic"]["canonical_security"],
            **addition["observation"],
            "new_sessions": ["2024-06-12", "2024-06-13"],
            "new_source_view_rows": 16,
        }
        for view in boundaries["current_month"]["adjustments"]:
            old = view["segments"][0]
            view["segments"] = [
                {
                    **old,
                    "row_end": 1,
                    "row_count": 1,
                    "to": "2024-06-12",
                    "last_timestamp": rows[0][0],
                    "reason_codes": ["certified_pre_entry_carry_forward_non_observation"],
                },
                {**old, "row_start": 2, "row_count": 1, "from": "2024-06-13", "first_timestamp": rows[1][0]},
                view["segments"][1],
            ]
        with patch.object(predecessor_continuation, "accept_report"):
            completed = predecessor_continuation.accept_completed_result(metadata, control, decision)
        self.assertEqual(["2024-06-13"], completed.decision["new_sessions"])
        output = compose_predecessor(completed, rows, policy=self.policy)
        self.assertEqual(8, output["added_source_view_rows"])
        protected = output["boundaries"]["current_month"]["adjustments"][0]["segments"][0]
        self.assertEqual("uncorrelated", protected["branch"])
        for change in (
            lambda meta: meta.update(group=["NEW", "unselected"]),
            lambda meta: meta["receipts"]["NEW"]["input_sources"].update(PEER="different"),
        ):
            changed = copy.deepcopy(metadata)
            change(changed)
            with patch.object(predecessor_continuation, "accept_report"), self.assertRaises(ValueError):
                predecessor_continuation.accept_completed_result(changed, control, decision)
        decision.pop("canonical_security")
        with patch.object(predecessor_continuation, "accept_report"), self.assertRaises(ValueError):
            predecessor_continuation.accept_completed_result(metadata, control, decision)


if __name__ == "__main__":
    unittest.main()

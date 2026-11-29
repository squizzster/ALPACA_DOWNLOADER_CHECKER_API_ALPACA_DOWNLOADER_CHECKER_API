"""Prepared borrowed peers retain frozen provenance without reopening decisions."""

from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from libs.alpaca_lineage_build import storage
from libs.alpaca_lineage_build.contract import LineageError
from libs.alpaca_lineage_build.correlation_policy import load_authorized_policy, load_policy
from libs.alpaca_lineage_build.prepared_recovery import PreparedCandidate
from libs.alpaca_lineage_build.retained_recovery import RecoveryGroup, RecoverySelection


class MixedPolicyJournalTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.current = load_authorized_policy().provenance()
        cls.prior = load_policy(
            Path(__file__).parents[1] / "resources/alpaca_security_correlation_v107_legacy_policy.yaml"
        ).provenance()

    def journal(self):
        policies = {"NEW": self.current, "PEER": self.prior}
        return {
            "schema_version": storage.VERSION,
            "correlation_policy": self.current,
            "sources": {"NEW": "b" * 64, "PEER": "d" * 64},
            "index_updates": {
                name: {
                    "correlation_policy": policy,
                    "source_sha256": "b" * 64 if name == "NEW" else "d" * 64,
                    "projection": {"retained_recovery": {"version": 1, "operation_id": "c" * 64}},
                }
                for name, policy in policies.items()
            },
            "documents": {
                f"{name}/lineage.manifest.json": {"symbol": name, "correlation_policy": policy}
                for name, policy in policies.items()
            },
            "prepared_policy_provenance": {
                "version": 1,
                "operation_id": "c" * 64,
                "changed_sources": ["NEW"],
                "borrowed_sources": {
                    "PEER": {
                        "receipt_generation": "e" * 64,
                        "source_generation": "d" * 64,
                        "correlation_policy": self.prior,
                    }
                },
            },
        }

    def test_frozen_per_source_provenance_requires_no_current_inference_or_storage(self):
        with patch.object(Path, "open", side_effect=AssertionError("upstream read")):
            storage._validate_journal_policy(self.journal())
        unscoped = self.journal()
        unscoped.pop("prepared_policy_provenance")
        with self.assertRaisesRegex(LineageError, "inconsistent"):
            storage._validate_journal_policy(unscoped)

    def test_altered_frozen_scope_or_output_is_rejected(self):
        for mutate in (
            lambda v: v["prepared_policy_provenance"].update(version=2),
            lambda v: v["prepared_policy_provenance"].update(changed_sources=["PEER"]),
            lambda v: v["prepared_policy_provenance"]["borrowed_sources"].update(OTHER={}),
            lambda v: v["prepared_policy_provenance"]["borrowed_sources"]["PEER"].update(
                receipt_generation="bad"
            ),
            lambda v: v["prepared_policy_provenance"]["borrowed_sources"]["PEER"].update(
                source_generation="f" * 64
            ),
            lambda v: v["prepared_policy_provenance"]["borrowed_sources"]["PEER"].update(
                correlation_policy=self.current
            ),
            lambda v: v["index_updates"]["PEER"].update(correlation_policy=self.current),
            lambda v: v["documents"]["PEER/lineage.manifest.json"].update(correlation_policy=self.current),
            lambda v: v["index_updates"]["NEW"]["projection"].update(retained_recovery={}),
        ):
            journal = deepcopy(self.journal())
            mutate(journal)
            with self.assertRaises(LineageError):
                storage._validate_journal_policy(journal)

    def test_publication_consumes_typed_constructed_peer_identity_not_semantic_reproof(self):
        class ClosedDecision:
            def __eq__(self, other):
                raise AssertionError("closed semantic decision compared again")

        store = Path("/data/alpaca/example")
        group = RecoveryGroup(
            ("NEW", "PEER"),
            {"NEW": "b" * 64, "PEER": "d" * 64},
            {"NEW": "a" * 64, "PEER": "e" * 64},
            "c" * 64,
        )
        previous = {"PEER": {"correlation_policy": self.prior, "closed": ClosedDecision()}}
        peer = {
            **previous["PEER"],
            "closed": ClosedDecision(),
            "source_sha256": group.pricing["PEER"],
            "input_sources": group.pricing,
            "retained_recovery": group.completion(),
        }
        receipts = {"NEW": {"correlation_policy": self.current}, "PEER": peer}
        prepared = PreparedCandidate(receipts, {}, previous, self.current, {}, unchanged_sources=("PEER",))
        selection = RecoverySelection(store, self.current["semantic_sha256"], (group,), prepared=prepared)
        index = {
            "symbols": {
                "PEER": {
                    "sha256": group.receipts["PEER"],
                    "source_sha256": group.pricing["PEER"],
                    "correlation_policy": self.prior,
                }
            }
        }
        with patch.object(Path, "open", side_effect=AssertionError("upstream read")):
            policy, scope = storage._prepared_policy_scope(
                store, index, receipts, {"PEER": {}}, previous, selection
            )
        self.assertIs(policy, self.current)
        self.assertEqual(scope["borrowed_sources"]["PEER"]["receipt_generation"], group.receipts["PEER"])
        with self.assertRaises(LineageError):
            storage._prepared_policy_scope(
                store, index, {**receipts, "PEER": dict(peer)}, {"PEER": {}}, previous, selection
            )
        with self.assertRaises(LineageError):
            storage._prepared_policy_scope(
                store, index, receipts, {"PEER": {}}, previous, replace(selection, prepared=None)
            )
        index["symbols"]["PEER"]["sha256"] = "f" * 64
        with self.assertRaises(LineageError):
            storage._prepared_policy_scope(store, index, receipts, {"PEER": {}}, previous, selection)

"""A bounded rule promotion preserves exact completed policy provenance."""

from copy import deepcopy
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from test_alpaca_end_of_day_api import NativeCase
from test_alpaca_split_predecessor_candidate import episode_case

from libs.alpaca_lineage_build import contract, storage
from libs.alpaca_lineage_build.correlation_policy import load_authorized_policy, load_policy
from libs.alpaca_lineage_build.correlation_policy_contract import (
    RETAINED_V107_SEMANTIC_SHA256,
    RETAINED_V110_SEMANTIC_SHA256,
)
from libs.alpaca_lineage_build.transform import correlate


class BoundedPolicyCompatibilityTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.frozen = load_policy("resources/alpaca_security_correlation_v107_legacy_policy.yaml")
        cls.current = load_authorized_policy()
        cls.versions = contract.versions()

    def completed(self):
        return {
            "computation_revision": contract.COMPUTATION_REVISION,
            "versions": {
                **self.versions,
                "correlation": 107,
                "correlation_policy_sha256": RETAINED_V107_SEMANTIC_SHA256,
            },
            "correlation_policy": self.frozen.provenance(),
        }

    def test_frozen_control_is_exact_and_never_restamped_or_reopened(self):
        self.assertEqual(self.frozen.semantic_sha256, RETAINED_V107_SEMANTIC_SHA256)
        self.assertEqual(self.current.implementation_correlation_version, 111)
        completed = self.completed()
        before = deepcopy(completed)
        with (
            patch.object(Path, "open", side_effect=AssertionError("accepted policy reopened")),
            patch.object(Path, "iterdir", side_effect=AssertionError("store crawl")),
        ):
            self.assertTrue(contract.reusable_decision(completed))
            self.assertFalse(contract.current_decision(completed))
        self.assertEqual(completed, before)

    def test_changed_policy_calendar_revision_and_future_contract_do_not_inherit_acceptance(self):
        for mutate in (
            lambda item: item.update(computation_revision=1),
            lambda item: item["versions"].update(calendar_sha256="0" * 64),
            lambda item: item["versions"].update(correlation_policy_sha256="0" * 64),
            lambda item: item["correlation_policy"].update(semantic_sha256="0" * 64),
            lambda item: item["correlation_policy"].update(policy_role="research"),
            lambda item: item["correlation_policy"].update(execution_profile="correlation_v108_policy_engine"),
            lambda item: item["correlation_policy"]["implementation"].update(correlation_version=108),
        ):
            document = self.completed()
            mutate(document)
            with self.subTest(document=document):
                self.assertFalse(contract.reusable_decision(document))
        with (
            patch.object(contract, "PRODUCTION_CORRELATION_VERSION", 112),
            patch.object(contract, "CORRELATION_VERSION", 112),
        ):
            self.assertFalse(contract.reusable_decision(self.completed()))

    def test_historical_rename_promotion_keeps_exact_previous_decisions_on_retry(self):
        frozen = load_policy("resources/alpaca_security_correlation_v110_legacy_policy.yaml")
        self.assertEqual(frozen.semantic_sha256, RETAINED_V110_SEMANTIC_SHA256)
        completed = {
            "computation_revision": contract.COMPUTATION_REVISION,
            "versions": {
                **self.versions,
                "correlation": 110,
                "correlation_policy_sha256": frozen.semantic_sha256,
            },
            "correlation_policy": frozen.provenance(),
        }
        before = deepcopy(completed)
        with (
            patch.object(Path, "open", side_effect=AssertionError("completed inputs reopened")),
            patch.object(Path, "iterdir", side_effect=AssertionError("store crawl")),
        ):
            self.assertTrue(contract.reusable_decision(completed))
            self.assertFalse(contract.current_decision(completed))
            self.assertEqual(completed, before)
            for section, field in (
                ("versions", "correlation_policy_sha256"),
                ("correlation_policy", "semantic_sha256"),
            ):
                changed = deepcopy(completed)
                changed[section][field] = self.current.semantic_sha256
                self.assertFalse(contract.reusable_decision(changed))

    def test_new_generic_split_episode_uses_promoted_rules_and_preserves_control_scope(self):
        for symbol in ("VQNEW", "ZQNEW"):
            evidence, inputs = episode_case(symbol)
            with (
                self.subTest(symbol=symbol),
                patch.object(Path, "open", side_effect=AssertionError("retained input reread")),
            ):
                control = correlate(
                    Path("/data/alpaca"), inputs, dict.fromkeys(inputs, evidence), policy=self.frozen
                )[symbol]
                current = correlate(
                    Path("/data/alpaca"), inputs, dict.fromkeys(inputs, evidence), policy=self.current
                )[symbol]
            self.assertGreater(control["uncorrelated"]["row_count"], 0)
            self.assertEqual(current["uncorrelated"]["row_count"], 0)
            self.assertEqual(current["current_source_ownership"], control["current_source_ownership"])
            self.assertEqual(current["uuid_lineage_edges"], control["uuid_lineage_edges"])


class FuturePolicyPublicationTests(NativeCase):
    def test_new_generic_symbols_publish_current_policy_without_promoting_accepted_peers(self):
        baseline = storage.read_index(self.root)["symbols"]["TEST"]
        for name in ("YXNEXT", "ZQALT"):
            self.add_symbol(name)
        index = storage.read_index(self.root)["symbols"]
        self.assertEqual(index["TEST"], baseline)
        for name in ("YXNEXT", "ZQALT"):
            self.assertEqual(index[name]["versions"]["correlation"], 111)
            self.assertEqual(
                index[name]["correlation_policy"]["execution_profile"], "correlation_v111_policy_engine"
            )
            self.assertTrue(contract.current_decision(index[name]))

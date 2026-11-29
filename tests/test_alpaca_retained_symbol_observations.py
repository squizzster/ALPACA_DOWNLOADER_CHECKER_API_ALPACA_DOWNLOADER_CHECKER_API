"""Native timestamped lookups cross inference handoffs without evidence mutation."""

import unittest
from contextlib import contextmanager
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock, patch

import test_alpaca_lineage_debug as debug_fixtures
import yaml

from libs.alpaca_lineage_build import group_engine, policy_engine, projection, transform
from libs.alpaca_lineage_debug.policy import DEFAULT_POLICY
from libs.alpaca_lineage_policy_lab import comparison


def observation(symbol="FUTURE"):
    return {
        "lookup_kind": "symbol",
        "lookup": symbol,
        "outcome": "found",
        "http_status": 200,
        "source": "asset_catalogue",
        "catalogue_observed_at_utc": "2026-11-28T09:00:00Z",
        "asset": {"id": "native-id", "symbol": symbol, "class": "us_equity", "status": "active"},
    }


class NativeObservationHandoffTests(unittest.TestCase):
    def test_component_lends_the_retained_lookup_without_reconstructing_its_date(self):
        native = observation()
        evidence = {"FUTURE": {"catalogue_observed_at_utc": "2026-11-29T09:00:00Z", "identities": []}}
        original = deepcopy(evidence)
        services = SimpleNamespace(correlate=Mock(return_value={"FUTURE": {}}), event=Mock())
        with patch.object(
            projection, "last_observed_symbol_lookup", side_effect=AssertionError("lookup reconstructed")
        ):
            group_engine.correlate_components(
                "/unused",
                {"FUTURE": SimpleNamespace(source_sha256="selected", materialization_scope="selected")},
                evidence,
                {"FUTURE": {"last_observed_symbol_lookup": native}},
                {"FUTURE": []},
                {},
                policy=object(),
                retain=False,
                services=services,
            )
        self.assertIs(services.correlate.call_args.kwargs["retained_symbol_observations"]["FUTURE"], native)
        self.assertEqual(original, evidence)

    def test_transform_and_shared_evaluator_lend_the_same_observations(self):
        observations = {"FUTURE": observation()}
        inputs = {"FUTURE": SimpleNamespace()}
        evidence = {"FUTURE": {}}
        policy = SimpleNamespace(schema_version=4, provenance=lambda: {})
        with patch.object(policy_engine, "correlate_schema_four", return_value=({"FUTURE": {}}, {})) as owner:
            transform.correlate(
                "/unused", inputs, evidence, policy=policy, retained_symbol_observations=observations
            )
        self.assertIs(owner.call_args.kwargs["retained_symbol_observations"], observations)
        self.assertEqual({"FUTURE": {}}, evidence)

    def test_retry_keeps_completed_cache_but_a_different_observation_invalidates_it(self):
        inputs = {"FUTURE": SimpleNamespace(source_sha256="selected")}
        evidence = {"FUTURE": {}}
        policy = SimpleNamespace(implementation_correlation_version=108)
        native = observation()

        def construct(policy, *, retained_symbol_observations):
            return SimpleNamespace(
                former_ticker_occupation=False,
                cash_due_bill_continuations=False,
                closed_departure_current_sources=True,
                retained_symbol_observations=retained_symbol_observations,
            )

        def cache(observations):
            return policy_engine._selected_group_cache(
                "/unused",
                policy,
                inputs,
                evidence,
                selected_group=["FUTURE"],
                unavailable_pricing=[],
                retained_symbol_observations=observations,
            )

        with patch.object(policy_engine, "_correlation_cache", side_effect=construct) as owner:
            first = cache({"FUTURE": native})
            first.completed_decision = object()
            self.assertIs(first, cache({"FUTURE": native}))
            self.assertEqual(1, owner.call_count)
            changed = cache({"FUTURE": {**native, "catalogue_observed_at_utc": "2026-11-29T09:00:00Z"}})
            self.assertIsNot(first, changed)
            self.assertEqual(2, owner.call_count)
        self.assertIs(first.retained_symbol_observations["FUTURE"], native)


class PairedObservationHandoffTests(unittest.TestCase):
    setUp = debug_fixtures.DebugStoreTests.setUp

    def test_both_arms_share_one_selected_native_lookup_and_leave_evidence_unchanged(self):
        value = yaml.safe_load(self.policy.read_text())
        value["execution"]["established_fixed_point"]["row_rules"] = []
        self.policy.write_text(yaml.safe_dump(value))
        native = observation("GOOG")
        snapshot_owner = comparison.reader_snapshot
        held = []

        @contextmanager
        def snapshot(*args, **kwargs):
            with snapshot_owner(*args, **kwargs) as selected:
                receipt = selected["receipts"]["GOOG"]
                receipt["last_observed_symbol_lookup"] = native
                held.append((receipt["evidence"], deepcopy(receipt["evidence"])))
                yield selected

        with (
            patch.object(comparison, "reader_snapshot", snapshot),
            patch.object(comparison, "correlate", wraps=comparison.correlate) as correlate,
            patch.object(
                projection, "last_observed_symbol_lookup", side_effect=AssertionError("lookup reconstructed")
            ),
        ):
            report = debug_fixtures.request(
                "run",
                store=str(self.store),
                policy=str(self.policy),
                control_policy=str(DEFAULT_POLICY),
                symbols=["GOOG"],
            )
        self.assertTrue(report["execution_complete"], report)
        self.assertEqual(2, correlate.call_count)
        first, second = (call.kwargs["retained_symbol_observations"] for call in correlate.call_args_list)
        self.assertIs(first, second)
        self.assertIs(first["GOOG"], native)
        self.assertEqual(1, len(held))
        self.assertEqual(held[0][0], held[0][1])


if __name__ == "__main__":
    unittest.main()

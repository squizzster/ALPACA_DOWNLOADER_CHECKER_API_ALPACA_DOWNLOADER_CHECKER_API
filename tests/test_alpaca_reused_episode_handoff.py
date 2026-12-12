"""Native dated observations and completed reused-label ownership boundaries."""

import unittest
from copy import deepcopy
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

from test_alpaca_resumed_departure_episode import episode_case

from libs.alpaca_end_of_day_security_correlation import closed_departure, paired_symbol_observation
from libs.alpaca_end_of_day_security_correlation.row_correlation import CorrelationCache
from libs.alpaca_lineage_build import contract
from libs.alpaca_lineage_build.continuation import _valid_current_source_handoff
from libs.alpaca_lineage_build.correlation_policy import load_authorized_policy, load_policy


def observed_case():
    case = episode_case()
    lineage, current = case["lineage"], case["current_asset"]
    current.update(exchange="NASDAQ", status="active", tradable=True)
    lookup = {
        "lookup_kind": "symbol",
        "lookup": case["symbol"],
        "source": "asset_catalogue",
        "found": True,
        "http_status": 200,
        "outcome": "found",
        "asset": current,
        "catalogue_observed_at_utc": case["observed_at"],
    }
    lineage["asset_lookups"].append(lookup)
    source = case["work_items"][0][1]
    last = case["work_items"][0][2][-1]
    lineage["catalogue_observed_at_utc"] = (last + timedelta(days=5)).isoformat() + "T12:00:00+00:00"
    return case, source, last, deepcopy(lookup)


class ReusedEpisodeHandoffTests(unittest.TestCase):
    def test_native_paired_observation_survives_later_aggregate_timestamp(self):
        case, source, last, retained = observed_case()
        args = case["symbol"], case["lineage"], source, last, case["current_asset"]
        self.assertIsNone(paired_symbol_observation.observed_at(*args))
        with patch.object(Path, "open", side_effect=AssertionError("retained evidence reread")):
            self.assertEqual(paired_symbol_observation.observed_at(*args, retained), case["observed_at"])
        self.assertGreater(case["lineage"]["catalogue_observed_at_utc"], retained["catalogue_observed_at_utc"])

    def test_observation_binding_rejects_changed_uuid_cutoff_and_naive_or_old_witness(self):
        for change in (
            lambda value: value["asset"].update(id="rival"),
            lambda value: value.update(lookup="OTHER"),
            lambda value: value["asset"].update(exchange="OTC"),
            lambda value: value.update(catalogue_observed_at_utc="2019-01-01T12:00:00+00:00"),
            lambda value: value.update(catalogue_observed_at_utc="2020-12-01T12:00:00"),
            lambda value: value.update(found=False),
        ):
            case, source, last, retained = observed_case()
            change(retained)
            self.assertIsNone(
                paired_symbol_observation.observed_at(
                    case["symbol"], case["lineage"], source, last, case["current_asset"], retained
                )
            )

    def test_completed_ownership_survives_phase_and_append_without_reassessment(self):
        proof = closed_departure.ResumedDepartureOwnership(
            "FUTURE",
            "new",
            "2020-10-01",
            "2020-10-02",
            "old",
            "rename",
            "2020-01-02",
            "2020-01-02",
            "2020-09-30",
            "2020-10-03T12:00:00+00:00",
        )
        observations = {"FUTURE": {"native": True}}
        cache = CorrelationCache(resumed_departure_episodes=True, retained_symbol_observations=observations)
        with patch(
            "libs.alpaca_end_of_day_security_correlation.row_correlation.assess_current_source",
            return_value=proof,
        ) as producer:
            self.assertIs(cache.current_source_ownership("FUTURE", {}, (), (), (), None), proof)
            second = CorrelationCache(resumed_departure_episodes=True)
            second.inherit_continuity(cache)
            self.assertIs(second.current_source_ownership("FUTURE", {}, (), (), (), None), proof)
            self.assertIs(second.retained_symbol_observations, observations)
            producer.assert_called_once()
        report = proof.to_report()
        self.assertTrue(_valid_current_source_handoff({"symbol": "FUTURE", "current_source_ownership": report}))
        self.assertEqual(closed_departure.restore_current_source(report), proof)
        with patch.object(closed_departure, "current_asset", return_value={"id": "new"}):
            extended = closed_departure.continue_current_source(report, {}, "2020-10-05")
        self.assertEqual(extended.first, proof.first)
        self.assertTrue(extended.contains(date(2020, 10, 5)))
        invalid = {**report, "inert_last": report["first"]}
        self.assertFalse(
            _valid_current_source_handoff({"symbol": "FUTURE", "current_source_ownership": invalid})
        )

    def test_current_policy_registers_both_rules_without_changing_frozen_control(self):
        current = load_authorized_policy()
        frozen = load_policy("resources/alpaca_security_correlation_v108_legacy_policy.yaml")
        rules = {
            "historical_same_issue_rename_before_reuse_gap",
            closed_departure.ResumedDepartureOwnership.method,
        }
        self.assertTrue(rules <= {item.name for item in current.row_rules})
        self.assertFalse(rules & {item.name for item in frozen.row_rules})
        accepted = {
            "computation_revision": contract.COMPUTATION_REVISION,
            "versions": {
                **contract.versions(),
                "correlation": 108,
                "correlation_policy_sha256": frozen.semantic_sha256,
            },
            "correlation_policy": frozen.provenance(),
        }
        with patch.object(Path, "open", side_effect=AssertionError("accepted policy reread")):
            self.assertTrue(contract.reusable_decision(accepted))
            self.assertFalse(contract.current_decision(accepted))
            with (
                patch.object(contract, "PRODUCTION_CORRELATION_VERSION", 112),
                patch.object(contract, "CORRELATION_VERSION", 112),
            ):
                self.assertFalse(contract.reusable_decision(accepted))


if __name__ == "__main__":
    unittest.main()

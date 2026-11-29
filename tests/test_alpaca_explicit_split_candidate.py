"""An opt-in split candidate cannot change the unchanged production cascade."""

import copy
import unittest
from dataclasses import replace
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from libs.alpaca_end_of_day_security_correlation import dated_current_anchor, row_correlation
from libs.alpaca_end_of_day_security_correlation.closed_departure import (
    IndependentPeerSplitOwnership,
    continue_current_source,
)
from libs.alpaca_end_of_day_security_correlation.split_source_candidate import NAME, separate_spinoff_components
from libs.alpaca_lineage_build import correlation_policy
from libs.alpaca_lineage_build.continuation import validate_handoff
from libs.alpaca_lineage_build.transform import correlate
from libs.alpaca_lineage_debug import policy as debug_policy
from libs.common.us_equity_market_session_calendar import us_market_hours_sha256
from tests.test_alpaca_dated_current_anchor import dated_current_case
from tests.test_alpaca_end_of_day_security_correlation import correlation_source, occupancy
from tests.test_alpaca_name_change_evidence import bars, inputs_for


def split_recipient_case(symbol="ZXPA", recipient_symbol="ZXRC"):
    evidence, inputs = dated_current_case(symbol, "split")
    recipient = {
        **evidence["identities"][-1],
        "id": "recipient-id",
        "symbol": recipient_symbol,
        "name": "Independent recipient common stock",
    }
    evidence["identities"].append(recipient)
    for kind, label in (("cusip", "333333333"), ("symbol", recipient_symbol)):
        evidence["asset_lookups"].append(
            {**evidence["asset_lookups"][0], "lookup_kind": kind, "lookup": label, "asset": recipient}
        )
    evidence["asset_lookups"][0]["source"] = "asset_catalogue"
    evidence["catalogue_observed_at_utc"] = "2024-06-19T12:00:00+00:00"
    evidence["queried_symbols"] = [symbol, recipient_symbol]
    evidence["corporate_actions"].append(
        {
            "id": "independent-spin",
            "action_type": "spin_off",
            "source_symbol": symbol,
            "source_cusip": "111111111",
            "source_rate": 1,
            "new_symbol": recipient_symbol,
            "new_cusip": "333333333",
            "new_rate": 0.5,
            "ex_date": "2024-05-01",
            "process_date": "2024-05-01",
        }
    )
    evidence["symbol_occupancy_evidence"].append(
        occupancy(
            recipient_symbol,
            "333333333",
            "recipient-id",
            action_type="spin_off",
            action_id="independent-spin",
            process_date="2024-05-01",
            role="new",
        )
    )
    inputs.update(
        inputs_for(
            {recipient_symbol: bars(("2024-06-17", "2024-06-18"), 200)},
            asofs={recipient_symbol: "2024-06-19"},
        )
    )
    for view in inputs.values():
        view.source["latest_request"]["end_exclusive"] = "2024-06-19"
        for download in view.downloads.values():
            download.manifest["request_to"] = "2024-06-19"
    return evidence, inputs


class ExplicitSplitCandidateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        legacy = correlation_policy.CANONICAL_POLICY_PATH.with_name(
            "alpaca_security_correlation_v107_legacy_policy.yaml"
        )
        cls.control = debug_policy.load_policy(legacy)
        raw, document = correlation_policy.read_policy_document(legacy)
        cls.document = copy.deepcopy(correlation_policy.policy_document(document))
        cls.document["implementation"]["correlation_version"] = correlation_policy.CORRELATION_VERSION
        cls.document["policy_role"] = debug_policy.RESEARCH_ROLE
        rows = cls.document["execution"]["established_fixed_point"]["row_rules"]
        rows.insert(rows.index("unique_uuid_candidate_with_warnings"), NAME)
        cls.candidate = debug_policy._compile_research_document(
            Path("/unused/candidate.yaml"), raw, cls.document
        )
        us_market_hours_sha256()

    def evaluate(self, evidence, inputs, *, candidate=True):
        with patch.object(Path, "open", side_effect=AssertionError("unexpected evidence/storage read")):
            return correlate(
                Path("/unused"),
                inputs,
                dict.fromkeys(inputs, evidence),
                policy=self.candidate if candidate else self.control,
            )

    def test_opt_in_split_date_does_not_extend_predecessor_or_merge_recipient(self):
        for symbol, recipient in (("ZXPA", "ZXRC"), ("UYPA", "UYRC")):
            with self.subTest(symbol=symbol):
                evidence, inputs = split_recipient_case(symbol, recipient)
                with patch.object(
                    dated_current_anchor,
                    "separate_spinoff_components",
                    side_effect=AssertionError("candidate ran in unchanged control"),
                ):
                    control = self.evaluate(evidence, inputs, candidate=False)
                self.assertEqual("2024-06-18", control[symbol]["current_source_ownership"]["first"])
                with patch.object(
                    dated_current_anchor, "separate_spinoff_components", wraps=separate_spinoff_components
                ) as producer:
                    result = self.evaluate(evidence, inputs)
                self.assertEqual(1, producer.call_count)
                self.assertEqual("2024-06-14", result[symbol]["current_source_ownership"]["first"])
                self.assertEqual(4, result[symbol]["current_source_ownership"]["version"])
                self.assertEqual(16, result[symbol]["uncorrelated"]["row_count"])
                self.assertEqual(control[symbol]["uuid_lineage_edges"], result[symbol]["uuid_lineage_edges"])
                for segment in result[symbol]["correlated"]["segments"]:
                    self.assertNotIn("recipient-id", segment["security_identity"]["member_alpaca_asset_ids"])

                def ownership(report):
                    return [
                        {
                            key: segment.get(key)
                            for key in (
                                "canonical_security",
                                "security_identity",
                                "historical_symbol",
                                "observation_selection",
                                "observation_tickers",
                                "row_start",
                                "row_end",
                            )
                        }
                        for segment in report[recipient]["correlated"]["segments"]
                    ]

                self.assertEqual(ownership(control), ownership(result))

    def test_competing_owner_unknown_occupancy_and_incomplete_endpoint_are_not_independence(self):
        def competing_parent(evidence):
            evidence["symbol_occupancy_evidence"].append(
                occupancy(
                    "ZXPA",
                    "333333333",
                    "recipient-id",
                    action_type="cash_dividend",
                    action_id="rival",
                    process_date="2024-06-17",
                    role="symbol",
                )
            )

        def competing_recipient(evidence):
            evidence["symbol_occupancy_evidence"].append(
                occupancy(
                    "ZXRC",
                    "444444444",
                    "another-id",
                    action_type="cash_dividend",
                    action_id="rival",
                    process_date="2024-06-17",
                    role="symbol",
                )
            )

        def unknown_recipient(evidence):
            competing_recipient(evidence)
            evidence["symbol_occupancy_evidence"][-1]["asset_id"] = None

        for change in (
            competing_parent,
            competing_recipient,
            unknown_recipient,
            lambda evidence: evidence["corporate_actions"][-1].update(new_cusip="unknown"),
            lambda evidence: evidence["corporate_actions"][-1].update(new_rate=0),
            lambda evidence: evidence["corporate_actions"][-1].update(ex_date="2024-06-17"),
        ):
            with self.subTest(change=change):
                evidence, inputs = split_recipient_case()
                change(evidence)
                proof = self.evaluate(evidence, inputs)["ZXPA"]["current_source_ownership"]
                self.assertTrue(proof is None or proof["first"] != "2024-06-14")

    def test_complete_mapping_and_every_overlapping_peer_remain_required(self):
        for change in ("missing_view_row", "unexplained_peer", "pinned_mapping", "no_split"):
            with self.subTest(change=change):
                evidence, inputs = split_recipient_case()
                if change == "missing_view_row":
                    download = inputs["ZXPA"].downloads["split.csv.gz"]
                    download.rows.pop(3)
                    download.manifest["rows"] -= 1
                elif change == "unexplained_peer":
                    inputs.update(inputs_for({"ZXOTHER": bars(("2024-06-17", "2024-06-18"))}))
                elif change == "pinned_mapping":
                    for download in inputs["ZXPA"].downloads.values():
                        download.manifest["asof"] = "2024-06-17"
                else:
                    evidence["corporate_actions"] = [
                        action for action in evidence["corporate_actions"] if action["id"] != "current-split"
                    ]
                proof = self.evaluate(evidence, inputs)["ZXPA"]["current_source_ownership"]
                self.assertTrue(proof is None or proof["first"] != "2024-06-14")

    def test_positive_completed_segment_is_reserved_and_continuation_reuses_proof(self):
        proof = IndependentPeerSplitOwnership(
            "ZXPA", "current-id", "2024-06-14", "2024-06-18", "222222222", "split"
        )
        dates = ("2024-06-13", "2024-06-14", "2024-06-17", "2024-06-18")
        values = bars(dates)
        source = correlation_source("ZXPA", asof="2024-06-19")
        evidence, _ = split_recipient_case()

        def original(context):
            if context.session_date == date(2024, 6, 17):
                return row_correlation._RowDecision(branch="correlated", asset_id="accepted-owner")
            return row_correlation._RowDecision(
                branch="uncorrelated", reason_codes=("no_security_identity_evidence",)
            )

        baseline = row_correlation.correlate_download_rows(
            values, source, evidence, [], row_rules=(row_correlation.RowCorrelationRule("original", original),)
        )
        accepted = baseline["correlated"][0]
        candidate_rule = row_correlation.CANDIDATE_ROW_CORRELATION_RULES[0]
        result = row_correlation.correlate_download_rows(
            values,
            source,
            evidence,
            [],
            row_rules=(candidate_rule, row_correlation.ROW_CORRELATION_RULES[-1]),
            current_source_ownership=proof,
            established_segments=(accepted,),
        )
        self.assertTrue(any(segment is accepted for segment in result["correlated"]))
        self.assertEqual("accepted-owner", accepted["canonical_security"]["alpaca_asset_id"])
        validate_handoff({"schema_version": 35, "symbol": "ZXPA", "current_source_ownership": proof.to_report()})
        with patch.object(
            dated_current_anchor, "separate_spinoff_components", side_effect=AssertionError("repeated proof")
        ):
            carried = continue_current_source(proof.to_report(), evidence, "2024-06-20")
        self.assertEqual("2024-06-14", carried.first)
        self.assertEqual("2024-06-20", carried.last)

    def test_canonical_semantics_and_production_admission_stay_unchanged(self):
        again = debug_policy.load_policy(
            correlation_policy.CANONICAL_POLICY_PATH.with_name(
                "alpaca_security_correlation_v107_legacy_policy.yaml"
            )
        )
        self.assertEqual(self.control.semantic_sha256, again.semantic_sha256)
        self.assertNotIn(NAME, [rule.name for rule in again.row_rules])
        self.assertNotEqual(self.control.semantic_sha256, self.candidate.semantic_sha256)
        production = copy.deepcopy(self.document)
        production["policy_role"] = "production"
        with self.assertRaises(correlation_policy.CorrelationPolicyError):
            correlation_policy._compile_schema_four(production, raw=b"candidate", path=Path("/unused"))
        disabled = replace(self.candidate, row_rules=self.control.row_rules)
        self.assertFalse(any(rule.name == NAME for rule in disabled.row_rules))

    def test_completed_non_observation_dispositions_precede_candidate_ownership(self):
        proof = IndependentPeerSplitOwnership(
            "ZXPA", "current-id", "2024-06-14", "2024-06-18", "222222222", "split"
        )
        source = correlation_source("ZXPA", asof="2024-06-19")
        evidence, _ = split_recipient_case()
        excluded = SimpleNamespace(
            symbol="ZXPA",
            first=date(2024, 6, 14),
            last=date(2024, 6, 14),
            asset_id="current-id",
            cusip="222222222",
        )
        for field, reason in (
            ("pre_entry_carry_forward_exclusions", "certified_pre_entry_carry_forward_non_observation"),
            ("terminal_carry_forward_exclusions", "terminal_nontrading_carry_forward"),
        ):
            with self.subTest(field=field):
                result = row_correlation.correlate_download_rows(
                    bars(("2024-06-14", "2024-06-17", "2024-06-18")),
                    source,
                    evidence,
                    [],
                    row_rules=(
                        row_correlation.CANDIDATE_ROW_CORRELATION_RULES[0],
                        row_correlation.ROW_CORRELATION_RULES[-1],
                    ),
                    current_source_ownership=proof,
                    name_change_assessment=replace(
                        row_correlation.NameChangeAssessment(), **{field: (excluded,)}
                    ),
                )
                self.assertEqual([reason], result["uncorrelated"][0]["reason_codes"])
                self.assertEqual(
                    (1, 1), (result["uncorrelated"][0]["row_start"], result["uncorrelated"][0]["row_end"])
                )
                self.assertEqual(2, sum(segment["row_count"] for segment in result["correlated"]))

"""Generic predecessor bounds consume accepted splits without widening them."""

import copy
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from libs.alpaca_end_of_day_security_correlation import row_correlation
from libs.alpaca_end_of_day_security_correlation import split_predecessor_candidate as candidate
from libs.alpaca_end_of_day_security_correlation.closed_departure import DatedCurrentAnchorOwnership
from libs.alpaca_end_of_day_security_correlation.name_change import NameChangeAssessment
from libs.alpaca_end_of_day_security_correlation.uuid_lineage import build_uuid_lineage_edges
from libs.alpaca_lineage_build import correlation_policy
from libs.alpaca_lineage_build.transform import correlate
from libs.alpaca_lineage_debug import policy as debug_policy
from libs.common.us_equity_market_session_calendar import us_market_hours_sha256
from tests.test_alpaca_dated_current_anchor import dated_current_case
from tests.test_alpaca_end_of_day_security_correlation import correlation_source, occupancy
from tests.test_alpaca_explicit_split_candidate import split_recipient_case
from tests.test_alpaca_name_change_evidence import bars


def episode_case(symbol="YXPA", *, recipient=False):
    evidence, inputs = split_recipient_case(symbol, "YXRC") if recipient else dated_current_case(symbol, "split")
    own = [item for item in evidence["corporate_actions"] if item.get("cusip") == "111111111"]
    for action, day in zip(own, ("2024-06-12", "2024-06-13")):
        action.update(ex_date=day, process_date=day)
    return evidence, inputs


class SplitPredecessorCandidateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        legacy = correlation_policy.CANONICAL_POLICY_PATH.with_name(
            "alpaca_security_correlation_v107_legacy_policy.yaml"
        )
        cls.control = debug_policy.load_policy(legacy)
        raw, document = correlation_policy.read_policy_document(legacy)
        document = copy.deepcopy(correlation_policy.policy_document(document))
        document["implementation"]["correlation_version"] = correlation_policy.CORRELATION_VERSION
        document["policy_role"] = debug_policy.RESEARCH_ROLE
        rules = document["execution"]["established_fixed_point"]["row_rules"]
        rules.insert(rules.index("unique_uuid_candidate_with_warnings"), candidate.NAME)
        cls.policy = debug_policy._compile_research_document(Path("/unused/stage2.yaml"), raw, document)
        us_market_hours_sha256()

    def evaluate(self, evidence, inputs, policy=None):
        with patch.object(Path, "open", side_effect=AssertionError("source/evidence reread")):
            return correlate(
                Path("/unused"), inputs, dict.fromkeys(inputs, evidence), policy=policy or self.policy
            )

    def producer(self, evidence, inputs, *, transform=None, peer_lineages=()):
        symbol = "YXPA"
        edges, _ = build_uuid_lineage_edges(evidence)
        work = [
            (
                download,
                {**correlation_source(symbol, asof="2024-06-19"), "adjustment": download.manifest["adjustment"]},
                tuple(date.fromisoformat(row["t"][:10]) for row in download.rows),
            )
            for download in inputs[symbol].downloads.values()
        ]
        for _, source, _ in work:
            source["request_to"] = "2024-06-19"
        complete_sources = {symbol: work}
        if transform is not None:
            transform(work, complete_sources)
        consensus = SimpleNamespace(all_authenticated_adjustments_agree=True, authenticated_adjustment_count=8)
        current = DatedCurrentAnchorOwnership(
            symbol, "current-id", "2024-06-14", "2024-06-18", "222222222", "current-split"
        )
        return candidate.assess(
            symbol,
            evidence,
            edges,
            work,
            consensus,
            current,
            complete=True,
            complete_sources=complete_sources,
            peer_lineages=peer_lineages,
        )

    def test_opt_in_owns_only_observed_predecessor_and_keeps_split_exact(self):
        for symbol in ("YXPA", "WQPA"):
            evidence, inputs = episode_case(symbol)
            with patch.object(candidate, "assess", side_effect=AssertionError("candidate ran in control")):
                control = self.evaluate(evidence, inputs, self.control)[symbol]
            with patch.object(candidate, "assess", wraps=candidate.assess) as assessment:
                result = self.evaluate(evidence, inputs)[symbol]
            self.assertEqual(1, assessment.call_count)
            self.assertEqual(control["current_source_ownership"], result["current_source_ownership"])
            self.assertEqual(control["uuid_lineage_edges"], result["uuid_lineage_edges"])
            self.assertEqual(0, result["uncorrelated"]["row_count"])
            owners = {
                segment["first_session_date"]: segment["canonical_security"]["alpaca_asset_id"]
                for segment in result["correlated"]["segments"]
                if segment["adjustment"] == "raw"
            }
            self.assertEqual("old-id", owners["2024-06-12"])
            self.assertEqual("current-id", owners["2024-06-14"])

    def test_canonical_composition_has_disjoint_predecessor_and_current_scopes(self):
        evidence, inputs = episode_case(recipient=True)
        result = self.evaluate(evidence, inputs, correlation_policy.load_authorized_policy())
        self.assertEqual(0, result["YXPA"]["uncorrelated"]["row_count"])
        self.assertEqual("2024-06-14", result["YXPA"]["current_source_ownership"]["first"])
        for segment in result["YXPA"]["correlated"]["segments"]:
            self.assertNotIn("recipient-id", segment["security_identity"]["member_alpaca_asset_ids"])
            if segment["first_session_date"] < "2024-06-14":
                self.assertEqual("old-id", segment["canonical_security"]["alpaca_asset_id"])
            else:
                self.assertEqual("current-id", segment["canonical_security"]["alpaca_asset_id"])

    def test_earlier_unknown_structure_and_successor_retro_dividend_do_not_expand_scope(self):
        evidence, inputs = episode_case()
        evidence["corporate_actions"].extend(
            (
                {
                    "id": "old-unexplained",
                    "action_type": "reverse_split",
                    "symbol": "YXPA",
                    "ex_date": "2024-01-02",
                    "process_date": "2024-01-02",
                },
                {
                    "id": "retro",
                    "action_type": "cash_dividend",
                    "symbol": "YXPA",
                    "cusip": "222222222",
                    "rate": 1,
                    "ex_date": "2024-06-12",
                    "process_date": "2024-06-12",
                },
            )
        )
        interval = self.producer(evidence, inputs)
        self.assertEqual(date(2024, 6, 12), interval.start_date_inclusive)
        self.assertFalse(interval.contains(date(2024, 1, 2)))
        self.assertFalse(interval.contains(date(2024, 6, 14)))

    def test_competition_and_structural_barrier_remain_unresolved(self):
        def rival(evidence):
            evidence["symbol_occupancy_evidence"].append(
                occupancy(
                    "YXPA",
                    "other-cusip",
                    "rival-id",
                    action_type="cash_dividend",
                    action_id="rival",
                    process_date="2024-06-12",
                    role="symbol",
                )
            )

        for change in (
            rival,
            lambda evidence: evidence["corporate_actions"].append(
                {
                    "id": "unexplained",
                    "action_type": "stock_merger",
                    "acquiree_symbol": "YXPA",
                    "effective_date": "2024-06-13",
                    "process_date": "2024-06-13",
                }
            ),
            lambda evidence: evidence["query"].update(corporate_actions_data_quality="partial"),
        ):
            evidence, inputs = episode_case()
            change(evidence)
            self.assertIsNone(self.producer(evidence, inputs))

    def test_gap_inert_rows_and_unexplained_peer_are_not_continuity(self):
        for mode in ("gap", "inert", "peer"):
            evidence, inputs = episode_case()

            def transform(work, sources):
                if mode == "peer":
                    sources["OTHER"] = work
                elif mode == "gap":
                    for index, (download, source, days) in enumerate(work):
                        download.rows.pop(1)
                        work[index] = download, source, days[:1] + days[2:]
                else:
                    for download, _, _ in work:
                        for row in download.rows[:2]:
                            row.update(v=0, n=0, vw=0)

            self.assertIsNone(self.producer(evidence, inputs, transform=transform))

    def test_independent_parent_distribution_and_alias_do_not_join_recipient(self):
        evidence, inputs = episode_case(recipient=True)
        spin = next(action for action in evidence["corporate_actions"] if action["id"] == "independent-spin")
        spin.update(ex_date="2024-06-12", process_date="2024-06-12")
        interval = self.producer(evidence, inputs)
        self.assertEqual("old-id", interval.asset_id)
        self.assertIn("independent-spin", interval.applied_rules[0].supporting_action_ids)
        spin["new_cusip"] = "111111111"
        self.assertIsNone(self.producer(evidence, inputs))

    def test_recipient_alias_uses_selected_peer_observations_and_rejects_rivals(self):
        evidence, inputs = episode_case(recipient=True)
        spin = next(action for action in evidence["corporate_actions"] if action["id"] == "independent-spin")
        spin.update(ex_date="2024-06-12", process_date="2024-06-12")
        peer = {
            "corporate_actions": [
                {
                    "id": "recipient-rename",
                    "action_type": "name_change",
                    "old_symbol": "YXRC.WI",
                    "new_symbol": "YXRC",
                    "old_cusip": "333333333",
                    "new_cusip": "333333333",
                    "process_date": "2024-06-12",
                }
            ],
            "symbol_occupancy_evidence": [
                occupancy(
                    "YXRC.WI",
                    "333333333",
                    "recipient-id",
                    action_type="name_change",
                    action_id="recipient-rename",
                    process_date="2024-06-12",
                    role="old",
                )
            ],
        }

        def include_peer(work, sources):
            sources["YXRC.WI"] = [(None, None, (date(2024, 6, 12), date(2024, 6, 13)))]

        self.assertIsNone(self.producer(evidence, inputs, transform=include_peer))
        self.assertIsNotNone(self.producer(evidence, inputs, transform=include_peer, peer_lineages=(peer,)))
        peer["symbol_occupancy_evidence"][0]["asset_id"] = "rival-id"
        self.assertIsNone(self.producer(evidence, inputs, transform=include_peer, peer_lineages=(peer,)))

    def test_carry_exclusions_remain_completed_and_do_not_get_reassigned(self):
        evidence, inputs = episode_case()
        interval = self.producer(evidence, inputs)
        for field, expected in (
            ("pre_entry_carry_forward_exclusions", "certified_pre_entry_carry_forward_non_observation"),
            ("terminal_carry_forward_exclusions", "terminal_nontrading_carry_forward"),
        ):
            item = SimpleNamespace(
                symbol="YXPA",
                first=date(2024, 6, 12),
                last=date(2024, 6, 12),
                asset_id="old-id",
                cusip="111111111",
            )
            assessment = NameChangeAssessment(**{field: (item,)})
            result = row_correlation.correlate_download_rows(
                bars(("2024-06-12", "2024-06-13")),
                correlation_source("YXPA", asof="2024-06-19"),
                evidence,
                [],
                split_predecessor_interval=interval,
                name_change_assessment=assessment,
                row_rules=(
                    row_correlation.CANDIDATE_ROW_CORRELATION_RULES[1],
                    row_correlation.ROW_CORRELATION_RULES[-1],
                ),
            )
            self.assertIn(expected, result["uncorrelated"][0]["reason_codes"])


if __name__ == "__main__":
    unittest.main()

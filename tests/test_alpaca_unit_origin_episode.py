"""Native unit origin plus separated trading can bound a current-only episode."""

import unittest
from copy import deepcopy
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from libs.alpaca_end_of_day_security_correlation.ticker_reuse_gap import AdjustmentSessionConsensus
from libs.alpaca_end_of_day_security_correlation.unit_origin_episode import assess
from libs.alpaca_pricing_download.contract import ADJUSTMENTS
from libs.common.us_equity_market_session_calendar import market_sessions_between


def episode_case(symbol="FUTURE"):
    days = tuple(date.fromisoformat(day) for day in market_sessions_between("2020-01-02", "2020-07-31"))[:110]
    first = days[102]
    labels = (symbol + "U", symbol, symbol + "R")
    cusips = ("111111111", "222222222", "333333333")
    assets = [
        {
            "id": label + "-uuid",
            "symbol": label,
            "name": label + " security",
            "class": "us_equity",
            "status": "active",
            "tradable": True,
            "exchange": "NASDAQ",
            "lookup_cusips": [cusip],
        }
        for label, cusip in zip(labels, cusips)
    ]
    action = {
        "id": "native-unit-origin",
        "action_type": "unit_split",
        "effective_date": first.isoformat(),
        "process_date": first.isoformat(),
    }
    for role, label, cusip in zip(("old", "new", "alternate"), labels, cusips):
        action.update({role + "_symbol": label, role + "_cusip": cusip, role + "_rate": 1})
    evidence = {
        "identities": assets,
        "asset_lookups": [
            {
                "lookup_kind": kind,
                "lookup": value,
                "found": True,
                "outcome": "found",
                "http_status": 200,
                "asset": asset,
            }
            for asset, cusip in zip(assets, cusips)
            for kind, value in (("symbol", asset["symbol"]), ("cusip", cusip))
        ],
        "corporate_actions": [action],
        "query": {
            "corporate_actions_data_quality": "complete",
            "corporate_actions_start": days[0].isoformat(),
            "corporate_actions_end": (days[-1] + timedelta(days=1)).isoformat(),
        },
        "unresolved_cusips": [],
    }
    rows = []
    for position, day in enumerate(days):
        inert = 2 <= position < 102
        value = "2" if position == 0 else "3" if position < 102 else str(10 + position - 102)
        rows.append(
            {
                "t": day.isoformat(),
                **dict.fromkeys(("o", "h", "l", "c"), value),
                "v": "0" if inert else "100",
                "n": "0" if inert else "2",
                "vw": "0" if inert else value,
            }
        )
    work = [
        (SimpleNamespace(rows=deepcopy(rows)), {"symbol": symbol, "adjustment": mode}, days)
        for mode in ADJUSTMENTS
    ]
    consensus = AdjustmentSessionConsensus(len(ADJUSTMENTS), tuple(ADJUSTMENTS), True, "accepted-grid")
    sources = dict.fromkeys(labels, ())
    sources[symbol] = work
    return evidence, work, consensus, sources


class UnitOriginEpisodeTests(unittest.TestCase):
    def evaluate(self, case):
        evidence, work, consensus, sources = case
        return assess("FUTURE", evidence, work, consensus, complete=True, complete_sources=sources)

    def test_separated_episode_owns_only_current_component_with_no_research_or_storage(self):
        case = episode_case()
        with patch.object(Path, "open", side_effect=AssertionError("runtime file access")):
            result = self.evaluate(case)
        self.assertIsNotNone(result)
        self.assertEqual(result.asset_id, "FUTURE-uuid")
        self.assertEqual(result.first, case[1][0][2][102])
        self.assertEqual(result.inert_first, case[1][0][2][2])
        self.assertEqual(result.inert_last, case[1][0][2][101])
        self.assertEqual(result.to_report()["action_id"], "native-unit-origin")
        self.assertNotIn("predecessor", result.to_report())

    def test_native_unit_action_alone_cannot_bound_continuous_trading_or_an_initial_carry(self):
        for mutation in ("continuous", "no_old_trade"):
            case = episode_case()
            for download, _, _ in case[1]:
                if mutation == "continuous":
                    for row in download.rows:
                        row.update(v="100", n="2", vw=row["c"])
                else:
                    for row in download.rows[:2]:
                        row.update(v="0", n="0", vw="0")
            self.assertIsNone(self.evaluate(case), mutation)

    def test_halt_without_unit_origin_rival_endpoint_and_mismatched_dates_do_not_match(self):
        for mutation in ("no_origin", "rival", "wrong_day", "incomplete"):
            case = episode_case()
            evidence = case[0]
            if mutation == "no_origin":
                evidence["corporate_actions"] = []
            elif mutation == "rival":
                evidence["asset_lookups"][3]["asset"] = {**evidence["asset_lookups"][3]["asset"], "id": "rival"}
            elif mutation == "wrong_day":
                action = evidence["corporate_actions"][0]
                action.update(
                    effective_date=case[1][0][2][103].isoformat(), process_date=case[1][0][2][103].isoformat()
                )
            else:
                evidence["query"]["corporate_actions_data_quality"] = "incomplete"
            self.assertIsNone(self.evaluate(case), mutation)

    def test_nonzero_activity_in_gap_or_disagreement_in_adjusted_view_vetoes(self):
        for view_positions in (range(len(ADJUSTMENTS)), (len(ADJUSTMENTS) - 1,)):
            case = episode_case()
            for position in view_positions:
                case[1][position][0].rows[50].update(v="10", n="1", vw="3")
            self.assertIsNone(self.evaluate(case))

    def test_multiple_long_inert_episodes_and_earlier_current_cusip_claim_veto(self):
        case = episode_case()
        days = case[1][0][2]
        following = tuple(
            date.fromisoformat(day)
            for day in market_sessions_between((days[-1] + timedelta(days=1)).isoformat(), "2021-07-31")
        )[:102]
        for index, (download, context, _) in enumerate(case[1]):
            additions = []
            for position, day in enumerate(following):
                value = "17" if position < 100 else str(20 + position - 100)
                inert = position < 100
                additions.append(
                    {
                        "t": day.isoformat(),
                        **dict.fromkeys(("o", "h", "l", "c"), value),
                        "v": "0" if inert else "100",
                        "n": "0" if inert else "2",
                        "vw": "0" if inert else value,
                    }
                )
            download.rows.extend(additions)
            case[1][index] = download, context, days + following
        self.assertIsNone(self.evaluate(case))
        case = episode_case()
        case[0]["corporate_actions"].append(
            {
                "id": "earlier-current-claim",
                "action_type": "cash_dividend",
                "symbol": "FUTURE",
                "cusip": "222222222",
                "rate": 1,
                "ex_date": "2020-01-03",
                "process_date": "2020-01-03",
            }
        )
        self.assertIsNone(self.evaluate(case))

    def test_unknown_peer_and_missing_consensus_remain_ordinary_assessment(self):
        evidence, work, consensus, sources = episode_case()
        sources["UNKNOWN"] = ()
        self.assertIsNone(assess("FUTURE", evidence, work, consensus, complete=True, complete_sources=sources))
        self.assertIsNone(assess("FUTURE", evidence, work, None, complete=True, complete_sources=sources))

    def test_equivalent_future_symbol_uses_same_native_rule(self):
        evidence, work, consensus, sources = episode_case("OTHER")
        result = assess("OTHER", evidence, work, consensus, complete=True, complete_sources=sources)
        self.assertIsNotNone(result)
        self.assertEqual(result.asset_id, "OTHER-uuid")

    def test_standard_requested_symbol_context_consumes_same_producer_scope(self):
        case = episode_case()
        for _, context, _ in case[1]:
            context["requested_symbol"] = context.pop("symbol")
        self.assertIsNotNone(self.evaluate(case))

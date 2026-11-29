"""Generic current ownership after a native departure and stale-price bridge."""

import unittest
from copy import deepcopy
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from libs.alpaca_end_of_day_security_correlation import (
    resumed_departure_episode,
    row_correlation,
    terminal_episode,
)
from libs.alpaca_end_of_day_security_correlation.ownership_interval_rules import TickerOwnershipInterval
from libs.alpaca_end_of_day_security_correlation.resumed_departure_episode import assess
from libs.alpaca_end_of_day_security_correlation.terminal_episode import PreparedSource, shared_inert_bridges
from libs.alpaca_end_of_day_security_correlation.uuid_lineage import UuidLineageEdge
from libs.alpaca_lineage_build.correlation_policy import load_authorized_policy
from libs.alpaca_lineage_build.transform import correlate
from libs.alpaca_pricing_download.contract import ADJUSTMENTS
from libs.common.us_equity_market_session_calendar import market_sessions_between
from tests.test_alpaca_name_change_evidence import bars, inputs_for, raw_segments, rename


def episode_case(symbol="FUTURE", *, changed_cusip=False):
    days = tuple(date.fromisoformat(day) for day in market_sessions_between("2020-01-02", "2021-01-31"))[:111]
    departure = days[3]
    through = (days[-1] + timedelta(days=1)).isoformat()
    current = {"id": "current-id", "symbol": symbol, "class": "us_equity"}
    old = {"id": "old-id", "symbol": "RENAMED", "class": "us_equity"}
    action = {
        "action_type": "name_change",
        "id": "native-departure",
        "old_symbol": symbol,
        "old_cusip": "111111111",
        "new_symbol": "RENAMED",
        "new_cusip": "222222222" if changed_cusip else "111111111",
        "process_date": departure.isoformat(),
    }
    evidence = {
        "identities": [old, current],
        "asset_lookups": [
            {
                "lookup_kind": "cusip",
                "lookup": "111111111",
                "found": True,
                "outcome": "found",
                "http_status": 200,
                "asset": old,
            }
        ],
        "corporate_actions": [action],
        "symbol_occupancy_evidence": [
            {
                "symbol": symbol,
                "cusip": "111111111",
                "asset_id": "old-id",
                "evidence": [{"action_id": action["id"], "process_date": departure.isoformat()}],
            }
        ],
        "query": {
            "input_symbol": symbol,
            "corporate_actions_start": days[0].isoformat(),
            "corporate_actions_end": through,
            "corporate_actions_data_quality": "complete",
        },
    }
    interval = TickerOwnershipInterval(symbol, "111111111", "old-id", days[0], departure, ())
    edges = (
        []
        if changed_cusip
        else [
            UuidLineageEdge(
                "name_change",
                action["id"],
                departure,
                "old-id",
                symbol,
                "111111111",
                "old-id",
                "RENAMED",
                "111111111",
            )
        ]
    )
    rows = []
    for position, day in enumerate(days):
        inert = 3 <= position < 103 or position >= 108
        value = str(1 + position) if position < 3 else "3" if position < 103 else str(min(position, 107))
        rows.append(
            {
                "t": day.isoformat(),
                **dict.fromkeys(("o", "h", "l", "c"), value),
                "v": "0" if inert else "100",
                "n": "0" if inert else "2",
                "vw": "0" if inert else value,
            }
        )
    work = PreparedSource(
        [
            (
                SimpleNamespace(rows=deepcopy(rows)),
                {
                    "adjustment": mode,
                    "requested_symbol": symbol,
                    "asof": through,
                    "request_from": days[0].isoformat(),
                    "request_to": through,
                    "feed": "sip",
                    "timeframe": "1Day",
                },
                days,
            )
            for mode in ADJUSTMENTS
        ]
    )
    sources = {symbol: work, "RENAMED": (), "UNRELATED": ()}
    return {
        "symbol": symbol,
        "lineage": evidence,
        "intervals": (interval,),
        "edges": edges,
        "work_items": work,
        "current_asset": current,
        "observed_at": through + "T12:00:00+00:00",
        "complete_sources": sources,
    }


def canonical_episode_case(symbol="FUTURE", *, changed_cusip=False):
    case = episode_case(symbol, changed_cusip=changed_cusip)
    days = case["work_items"][0][2]
    through = case["work_items"][0][1]["request_to"]
    evidence = rename(
        same_uuid=not changed_cusip,
        same_cusip=not changed_cusip,
        old=symbol,
        new="RENAMED",
        when=days[3].isoformat(),
    )
    base = {"class": "us_equity", "exchange": "NASDAQ", "status": "active", "tradable": True}
    old = {
        **base,
        "id": "old-id",
        "symbol": symbol if changed_cusip else "RENAMED",
        "name": "Old issue",
        "lookup_cusips": ["old-cusip"],
    }
    current = {**base, "id": "current-id", "symbol": symbol, "name": "Current issue", "lookup_cusips": []}
    successor = (
        {**base, "id": "new-id", "symbol": "RENAMED", "name": "Successor", "lookup_cusips": ["new-cusip"]}
        if changed_cusip
        else old
    )
    if changed_cusip:
        old.update(status="inactive", tradable=False)
    identities = [old, current] + ([successor] if changed_cusip else [])
    lookups = [("symbol", symbol, current), ("symbol", "RENAMED", successor), ("cusip", "old-cusip", old)]
    if changed_cusip:
        lookups.append(("cusip", "new-cusip", successor))
    evidence.update(
        identities=identities,
        asset_lookups=[
            {
                "lookup_kind": kind,
                "lookup": value,
                "source": "asset_catalogue",
                "found": True,
                "outcome": "found",
                "http_status": 200,
                "asset": asset,
            }
            for kind, value, asset in lookups
        ],
        unresolved_cusips=[],
        catalogue_observed_at_utc=case["observed_at"],
        query=case["lineage"]["query"],
        queried_symbols=[symbol, "RENAMED"],
    )
    rows = deepcopy(case["work_items"][0][0].rows)
    for row in rows:
        row["t"] += "T05:00:00Z"
    histories = {symbol: rows, "RENAMED": bars([day.isoformat() for day in days[3:]], 20)}
    inputs = inputs_for(histories, asofs=dict.fromkeys(histories, through))
    for view in inputs.values():
        view.source["history_start"] = days[0].isoformat()
        view.source["latest_request"]["end_exclusive"] = through
        for download in view.downloads.values():
            download.manifest.update(request_from=days[0].isoformat(), request_to=through)
    return evidence, inputs, days


class ResumedDepartureEpisodeTests(unittest.TestCase):
    def test_canonical_complete_group_allocates_current_episode_and_preserves_inert_separator(self):
        policy = load_authorized_policy()
        for symbol, changed_cusip in (("FUTURE", False), ("NEXT", True)):
            with self.subTest(symbol=symbol):
                evidence, inputs, days = canonical_episode_case(symbol, changed_cusip=changed_cusip)
                with (
                    patch.object(resumed_departure_episode, "assess", wraps=assess) as producer,
                    patch.object(
                        row_correlation, "assess_current_source", wraps=row_correlation.assess_current_source
                    ) as source_producer,
                    patch.object(Path, "open", side_effect=AssertionError("storage/research read")),
                ):
                    reports = correlate(
                        Path("/data/alpaca"), inputs, dict.fromkeys(inputs, evidence), policy=policy
                    )
                self.assertEqual([symbol], [call.args[0] for call in producer.call_args_list])
                self.assertEqual(len(inputs), source_producer.call_count)
                self.assertEqual(set(inputs), {call.args[0] for call in source_producer.call_args_list})
                proof = reports[symbol]["current_source_ownership"]
                self.assertEqual(
                    (7, days[103].isoformat(), days[-1].isoformat()),
                    (proof["version"], proof["first"], proof["last"]),
                )
                current = [
                    segment
                    for segment in raw_segments(reports[symbol])
                    if segment["canonical_security"]["alpaca_asset_id"] == "current-id"
                ]
                self.assertEqual(8, sum(segment["row_count"] for segment in current))
                separator = [
                    segment
                    for segment in raw_segments(reports[symbol], "uncorrelated")
                    if "inert_carry_after_former_label_departure" in segment["reason_codes"]
                ]
                self.assertEqual(100, sum(segment["row_count"] for segment in separator))
                self.assertEqual(108 * 8, reports["RENAMED"]["correlated"]["row_count"])

    def test_row_rule_preserves_existing_carry_disposition_inside_new_bounds(self):
        from libs.alpaca_end_of_day_security_correlation.closed_departure import ResumedDepartureOwnership

        case = episode_case()
        proof = ResumedDepartureOwnership(case["symbol"], "current-id", **vars(assess(**case)))
        context = row_correlation._RowRuleContext(
            date.fromisoformat(proof.last),
            case["symbol"],
            None,
            frozenset(),
            [],
            {},
            None,
            None,
            current_source_ownership=proof,
        )
        protected = object()
        with patch.object(row_correlation, "_carry_forward_disposition", return_value=protected) as boundary:
            self.assertIs(row_correlation._apply_resumed_departure_rule(context), protected)
            boundary.assert_called_once_with(context)

    def test_native_departure_and_separated_tape_bound_current_without_unit_origin(self):
        for changed_cusip in (False, True):
            with self.subTest(changed_cusip=changed_cusip):
                case = episode_case(changed_cusip=changed_cusip)
                with (
                    patch.object(Path, "open", side_effect=AssertionError("storage/research access")),
                    patch("builtins.open", side_effect=AssertionError("storage/research access")),
                    patch("socket.socket", side_effect=AssertionError("provider access")),
                ):
                    result = assess(**case)
                self.assertIsNotNone(result)
                days = case["work_items"][0][2]
                self.assertEqual(result.first, days[103].isoformat())
                self.assertEqual(result.last, days[-1].isoformat())
                self.assertEqual(result.inert_first, days[3].isoformat())
                self.assertEqual(result.inert_last, days[102].isoformat())
                self.assertEqual(result.departed_asset_id, "old-id")
                self.assertEqual(result.departure_action_id, "native-departure")
                self.assertEqual(result.observed_at, case["observed_at"])
                self.assertEqual(len(case["edges"]), 0 if changed_cusip else 1)

    def test_accepts_future_label_and_unrelated_group_events(self):
        case = episode_case("NEXT")
        case["lineage"]["corporate_actions"].append(
            {
                "id": "unrelated",
                "action_type": "reverse_split",
                "symbol": "UNRELATED",
                "process_date": case["work_items"][0][2][105].isoformat(),
            }
        )
        self.assertIsNotNone(assess(**case))

    def test_consumes_completed_separator_without_recalculating_it(self):
        case = episode_case()
        self.assertEqual(shared_inert_bridges(case["work_items"]), ((3, 102),))
        with patch.object(terminal_episode, "_shared_inert_bridges", side_effect=AssertionError("repeated")):
            self.assertIsNotNone(assess(**case))

    def test_no_departure_same_uuid_pinned_mapping_or_missing_witness_does_not_allocate(self):
        for mutation in ("no-departure", "same-id", "pinned", "witness", "incomplete"):
            with self.subTest(mutation=mutation):
                case = episode_case()
                if mutation == "no-departure":
                    case["lineage"]["corporate_actions"] = []
                elif mutation == "same-id":
                    case["current_asset"]["id"] = "old-id"
                elif mutation == "pinned":
                    for _, context, _ in case["work_items"]:
                        context["asof"] = "2019-01-01"
                elif mutation == "witness":
                    case["observed_at"] = None
                else:
                    case["lineage"]["query"]["corporate_actions_data_quality"] = "incomplete"
                self.assertIsNone(assess(**case))

    def test_rival_occupants_and_late_old_claims_do_not_allocate(self):
        for owner in ("rival-id", "old-id", None):
            with self.subTest(owner=owner):
                case = episode_case()
                case["lineage"]["symbol_occupancy_evidence"].append(
                    {
                        "symbol": "FUTURE",
                        "asset_id": owner,
                        "cusip": "333333333",
                        "evidence": [
                            {"action_id": "competing", "process_date": case["work_items"][0][2][105].isoformat()}
                        ],
                    }
                )
                self.assertIsNone(assess(**case))

    def test_competing_interval_and_structural_action_do_not_allocate(self):
        for owner in ("rival", "old-id"):
            case = episode_case()
            case["intervals"] += (
                replace(
                    case["intervals"][0],
                    asset_id=owner,
                    end_date_exclusive=None,
                    start_date_inclusive=case["work_items"][0][2][105],
                ),
            )
            self.assertIsNone(assess(**case), owner)
        case = episode_case()
        case["lineage"]["corporate_actions"].append(
            {
                "id": "later-split",
                "action_type": "reverse_split",
                "symbol": "FUTURE",
                "process_date": case["work_items"][0][2][105].isoformat(),
            }
        )
        self.assertIsNone(assess(**case))

    def test_altered_adjustment_activity_or_carry_level_rejects(self):
        for mutation in ("activity", "wrong-close", "missing-old-trade", "missing-resumed-trade"):
            with self.subTest(mutation=mutation):
                case = episode_case()
                rows = case["work_items"][-1][0].rows
                if mutation == "activity":
                    rows[50].update(v="100", n="1")
                elif mutation == "wrong-close":
                    for row in rows[3:103]:
                        row.update(dict.fromkeys(("o", "h", "l", "c"), "999"))
                elif mutation == "missing-old-trade":
                    rows[2].update(v="0", n="0")
                else:
                    rows[103].update(v="0", n="0")
                self.assertIsNone(assess(**case))

    def test_departure_must_start_the_separator(self):
        case = episode_case()
        case["lineage"]["corporate_actions"][0]["process_date"] = case["work_items"][0][2][4].isoformat()
        self.assertIsNone(assess(**case))

    def test_exact_successor_copy_vetoes_but_different_prices_alone_do_not_supply_departure(self):
        case = episode_case()
        case["complete_sources"]["RENAMED"] = deepcopy(case["work_items"])
        self.assertIsNone(assess(**case))
        case["complete_sources"]["RENAMED"][0][0].rows[103]["v"] = "999"
        self.assertIsNotNone(assess(**case))
        case["lineage"]["corporate_actions"] = []
        self.assertIsNone(assess(**case))

    def test_second_long_separator_prevents_one_episode_assignment(self):
        case = episode_case()
        old_days = case["work_items"][0][2]
        following = tuple(
            date.fromisoformat(day)
            for day in market_sessions_between((old_days[-1] + timedelta(days=1)).isoformat(), "2021-02-01")
        )[:102]
        for index, (download, context, days) in enumerate(case["work_items"]):
            for position, day in enumerate(following):
                inert = position < 100
                value = "107" if inert else str(position)
                download.rows.append(
                    {
                        "t": day.isoformat(),
                        **dict.fromkeys(("o", "h", "l", "c"), value),
                        "v": "0" if inert else "100",
                        "n": "0" if inert else "2",
                        "vw": "0" if inert else value,
                    }
                )
            case["work_items"][index] = download, context, days + following
        self.assertIsNone(assess(**case))


if __name__ == "__main__":
    unittest.main()

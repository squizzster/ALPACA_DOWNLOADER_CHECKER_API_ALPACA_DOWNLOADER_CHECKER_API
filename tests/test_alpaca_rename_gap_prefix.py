"""An active renamed issue retains its own prefix before distinct ticker reuse."""

import unittest
from copy import deepcopy
from dataclasses import replace
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from libs.alpaca_end_of_day_security_correlation import rename_gap_prefix, row_correlation, ticker_reuse_gap
from libs.alpaca_end_of_day_security_correlation.ownership_interval_rules import TickerOwnershipInterval
from libs.alpaca_end_of_day_security_correlation.rename_gap_prefix import NAME, assess
from libs.alpaca_end_of_day_security_correlation.uuid_lineage import UuidLineageEdge
from libs.alpaca_lineage_build.correlation_policy import load_authorized_policy
from libs.alpaca_lineage_build.transform import correlate
from libs.alpaca_pricing_download.contract import ADJUSTMENTS
from libs.common.us_equity_market_session_calendar import market_sessions_between
from tests.test_alpaca_name_change_evidence import inputs_for, raw_segments, rename


def prefix_case(symbol="FUTURE"):
    days = tuple(
        date.fromisoformat(day)
        for day in (
            "2020-01-06",
            "2020-01-07",
            "2020-01-08",
            "2020-01-09",
            "2020-01-10",
            "2021-01-04",
            "2021-01-05",
            "2021-01-06",
        )
    )
    renamed = date(2020, 7, 15)
    old = {
        "id": "old-id",
        "symbol": "ALIAS",
        "class": "us_equity",
        "status": "active",
        "exchange": "OTC",
        "tradable": False,
    }
    current = {
        "id": "current-id",
        "symbol": symbol,
        "class": "us_equity",
        "status": "active",
        "exchange": "NASDAQ",
        "tradable": True,
    }
    action = {
        "id": "native-rename",
        "action_type": "name_change",
        "old_symbol": symbol,
        "new_symbol": "ALIAS",
        "old_cusip": "111111111",
        "new_cusip": "111111111",
        "process_date": renamed.isoformat(),
    }
    lineage = {
        "identities": [old, current],
        "asset_lookups": [
            {
                "lookup_kind": kind,
                "lookup": lookup,
                "found": True,
                "outcome": "found",
                "http_status": 200,
                "asset": asset,
            }
            for kind, lookup, asset in (
                ("cusip", "111111111", old),
                ("symbol", "ALIAS", old),
                ("symbol", symbol, current),
            )
        ],
        "corporate_actions": [action],
        "symbol_occupancy_evidence": [
            {
                "symbol": symbol,
                "asset_id": "old-id",
                "cusip": "111111111",
                "evidence": [{"action_id": action["id"], "process_date": renamed.isoformat()}],
            }
        ],
        "query": {
            "input_symbol": symbol,
            "corporate_actions_data_quality": "complete",
            "corporate_actions_start": "2020-01-01",
            "corporate_actions_end": "2021-01-07",
        },
    }
    interval = TickerOwnershipInterval(symbol, "111111111", "old-id", None, renamed, ())
    edge = UuidLineageEdge(
        "name_change", action["id"], renamed, "old-id", symbol, "111111111", "old-id", "ALIAS", "111111111"
    )
    rows = [
        {
            "t": day.isoformat(),
            **dict.fromkeys(("o", "h", "l", "c", "vw"), str(10 + index)),
            "v": "100",
            "n": "2",
        }
        for index, day in enumerate(days)
    ]
    work = [
        (SimpleNamespace(rows=deepcopy(rows)), {"requested_symbol": symbol, "adjustment": mode}, days)
        for mode in ADJUSTMENTS
    ]
    gap = SimpleNamespace(
        current_asset_status="active",
        current_asset_id="current-id",
        complete_current_suffix_eligible=True,
        active_current_suffix_eligible=False,
        right_suffix_conflicting_asset_uuid_evidence=(),
        left_observed_session=days[4],
        right_observed_session=days[5],
    )
    return {
        "symbol": symbol,
        "lineage": lineage,
        "intervals": (interval,),
        "edges": (edge,),
        "work_items": work,
        "gap": gap,
    }


def canonical_prefix_case(symbol="FUTURE"):
    case = prefix_case(symbol)
    evidence = rename(same_uuid=True, same_cusip=True, old=symbol, new="ALIAS", when="2020-07-15")
    old, current = case["lineage"]["identities"]
    old.update(name="Old issue", lookup_cusips=["old-cusip"])
    current.update(name="Current issue", lookup_cusips=[])
    evidence.update(
        identities=[old, current],
        asset_lookups=[
            {
                "lookup_kind": kind,
                "lookup": value,
                "asset": asset,
                "found": True,
                "outcome": "found",
                "http_status": 200,
            }
            for kind, value, asset in (
                ("symbol", symbol, current),
                ("symbol", "ALIAS", old),
                ("cusip", "old-cusip", old),
            )
        ],
        query=case["lineage"]["query"],
        queried_symbols=[symbol, "ALIAS"],
        unresolved_cusips=[],
    )
    rows = deepcopy(case["work_items"][0][0].rows)
    sessions = market_sessions_between("2020-01-06", "2020-01-10") + market_sessions_between(
        "2021-01-04", "2021-01-06"
    )
    for row, session in zip(rows, sessions, strict=True):
        row["t"] = session + "T05:00:00Z"
    histories = {symbol: rows, "ALIAS": []}
    inputs = inputs_for(histories, asofs=dict.fromkeys(histories, "2021-01-07"))
    for view in inputs.values():
        view.source["history_start"] = "2020-01-01"
        view.source["latest_request"]["end_exclusive"] = "2021-01-07"
        for download in view.downloads.values():
            download.manifest.update(request_from="2020-01-01", request_to="2021-01-07")
    return evidence, inputs


class RenameGapPrefixTests(unittest.TestCase):
    def test_canonical_complete_group_preserves_separate_prefix_and_current_suffix(self):
        policy = load_authorized_policy()
        for symbol in ("FUTURE", "NEXT"):
            with self.subTest(symbol=symbol):
                evidence, inputs = canonical_prefix_case(symbol)
                with (
                    patch.object(rename_gap_prefix, "assess", wraps=assess) as producer,
                    patch.object(Path, "open", side_effect=AssertionError("storage/research read")),
                ):
                    reports = correlate(
                        Path("/data/alpaca"), inputs, dict.fromkeys(inputs, evidence), policy=policy
                    )
                self.assertEqual(len(inputs), producer.call_count)
                self.assertEqual(set(inputs), {call.args[0] for call in producer.call_args_list})
                segments = raw_segments(reports[symbol])
                counts = {
                    owner: sum(
                        segment["row_count"]
                        for segment in segments
                        if segment["canonical_security"]["alpaca_asset_id"] == owner
                    )
                    for owner in ("old-id", "current-id")
                }
                self.assertEqual({"old-id": 5, "current-id": 3}, counts)
                self.assertEqual(0, reports[symbol]["uncorrelated"]["row_count"])
                self.assertTrue(
                    all(
                        segment["correlation_method"] == NAME
                        for segment in segments
                        if segment["canonical_security"]["alpaca_asset_id"] == "old-id"
                    )
                )

    def test_row_rule_preserves_existing_carry_disposition_for_supported_prefix(self):
        case = prefix_case()
        prefix = assess(**case)
        context = row_correlation._RowRuleContext(
            prefix.first,
            case["symbol"],
            None,
            frozenset(),
            [],
            {},
            None,
            None,
            rename_prefix=prefix,
        )
        protected = object()
        with patch.object(row_correlation, "_carry_forward_disposition", return_value=protected) as boundary:
            self.assertIs(row_correlation._apply_rename_gap_prefix_rule(context), protected)
            boundary.assert_called_once_with(context)

    def test_delayed_same_issue_alias_keeps_only_old_observations(self):
        case = prefix_case()
        with (
            patch.object(Path, "open", side_effect=AssertionError("storage/research access")),
            patch("builtins.open", side_effect=AssertionError("storage/research access")),
            patch("socket.socket", side_effect=AssertionError("provider access")),
            patch.object(
                ticker_reuse_gap, "assess_ticker_reuse_gap", side_effect=AssertionError("gap repeated")
            ),
            patch.object(
                ticker_reuse_gap,
                "adjustment_session_consensus",
                side_effect=AssertionError("consensus repeated"),
            ),
        ):
            result = assess(**case)
        self.assertIsNotNone(result)
        self.assertEqual((result.first, result.last), (date(2020, 1, 6), date(2020, 1, 10)))
        self.assertEqual(
            (result.asset_id, result.cusip, result.action_id), ("old-id", "111111111", "native-rename")
        )
        self.assertEqual(result.rename_date, date(2020, 7, 15))
        self.assertEqual(result.successor_symbol, "ALIAS")
        self.assertIs(result.interval, case["intervals"][0])
        self.assertFalse(result.contains(date(2020, 7, 15)))
        self.assertFalse(result.contains(date(2021, 1, 4)))
        self.assertEqual(NAME, "historical_same_issue_rename_before_reuse_gap")

    def test_future_labels_and_inactive_alias_use_same_rule(self):
        case = prefix_case("NEXT")
        for lookup in case["lineage"]["asset_lookups"][:2]:
            lookup["asset"]["status"] = "inactive"
        self.assertIsNotNone(assess(**case))

    def test_native_same_issue_edge_is_required(self):
        for changes in (
            {"edge_type": "stock_merger"},
            {"edge_type": "cash_merger"},
            {"successor_asset_id": "other-id"},
            {"successor_cusip": "222222222"},
            {"source_fact_id": "research-fact"},
            {"action_id": None},
            {"effective_date": date(2020, 1, 9)},
            {"effective_date": date(2021, 1, 4)},
        ):
            with self.subTest(changes=changes):
                case = prefix_case()
                case["edges"] = (replace(case["edges"][0], **changes),)
                self.assertIsNone(assess(**case))

    def test_gap_current_scope_and_competing_suffix_are_consumed(self):
        for changes in (
            {"current_asset_status": "inactive"},
            {"current_asset_id": "old-id"},
            {"complete_current_suffix_eligible": False},
            {"right_suffix_conflicting_asset_uuid_evidence": ({"asset_id": "rival"},)},
        ):
            with self.subTest(changes=changes):
                case = prefix_case()
                for key, value in changes.items():
                    setattr(case["gap"], key, value)
                self.assertIsNone(assess(**case))
        case = prefix_case()
        case["gap"].complete_current_suffix_eligible = False
        case["gap"].active_current_suffix_eligible = True
        self.assertIsNotNone(assess(**case))

    def test_different_alias_endpoint_and_competing_historical_owner_reject(self):
        for mutation in ("alias", "cusip", "rival", "interval"):
            with self.subTest(mutation=mutation):
                case = prefix_case()
                if mutation in {"alias", "cusip"}:
                    index = 1 if mutation == "alias" else 0
                    case["lineage"]["asset_lookups"][index]["asset"] = {
                        "id": "other",
                        "symbol": "ALIAS",
                        "class": "us_equity",
                    }
                elif mutation == "rival":
                    case["lineage"]["symbol_occupancy_evidence"].append(
                        {"symbol": "FUTURE", "asset_id": "rival", "cusip": "333333333"}
                    )
                else:
                    case["intervals"] += (replace(case["intervals"][0], asset_id="rival"),)
                self.assertIsNone(assess(**case))

    def test_later_birth_or_unclosed_interval_cannot_own_whole_prefix(self):
        for changes in ({"start_date_inclusive": date(2020, 1, 8)}, {"end_date_exclusive": None}):
            case = prefix_case()
            case["intervals"] = (replace(case["intervals"][0], **changes),)
            self.assertIsNone(assess(**case))

    def test_uninformative_prefix_in_one_adjustment_rejects(self):
        case = prefix_case()
        for row in case["work_items"][-1][0].rows[:5]:
            row.update(v="0", n="0", vw="0")
        self.assertIsNone(assess(**case))

    def test_long_inert_separator_inside_old_prefix_prevents_whole_prefix_assignment(self):
        case = prefix_case()
        prefix = tuple(date.fromisoformat(day) for day in market_sessions_between("2019-01-02", "2019-07-01"))[
            :105
        ]
        case["gap"].left_observed_session = prefix[-1]
        case["lineage"]["query"]["corporate_actions_start"] = "2019-01-01"
        for index, (download, context, days) in enumerate(case["work_items"]):
            rows = []
            for position, day in enumerate(prefix):
                inert = 2 <= position < 102
                value = "11" if inert else str(10 + position)
                rows.append(
                    {
                        "t": day.isoformat(),
                        **dict.fromkeys(("o", "h", "l", "c"), value),
                        "v": "0" if inert else "100",
                        "n": "0" if inert else "2",
                        "vw": "0" if inert else value,
                    }
                )
            download.rows = rows + download.rows[-3:]
            case["work_items"][index] = download, context, prefix + days[-3:]
        self.assertIsNone(assess(**case))

    def test_conflicting_action_or_unknown_occupancy_in_prefix_rejects(self):
        for mutation in ("action", "unknown"):
            case = prefix_case()
            if mutation == "action":
                case["lineage"]["corporate_actions"].append(
                    {
                        "action_type": "reverse_split",
                        "id": "competing",
                        "symbol": "FUTURE",
                        "process_date": "2020-01-08",
                    }
                )
            else:
                case["lineage"]["symbol_occupancy_evidence"].append(
                    {
                        "symbol": "FUTURE",
                        "asset_id": None,
                        "cusip": "333333333",
                        "evidence": [{"process_date": "2020-01-08"}],
                    }
                )
            self.assertIsNone(assess(**case))

    def test_incomplete_query_and_multiple_native_candidates_reject(self):
        case = prefix_case()
        case["lineage"]["query"]["corporate_actions_data_quality"] = "partial"
        self.assertIsNone(assess(**case))
        case = prefix_case()
        case["edges"] += (replace(case["edges"][0], action_id="second-rename"),)
        case["lineage"]["corporate_actions"].append(
            {**case["lineage"]["corporate_actions"][0], "id": "second-rename"}
        )
        self.assertIsNone(assess(**case))


if __name__ == "__main__":
    unittest.main()

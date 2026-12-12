"""Missing endpoints use accepted dated routes without repeating completed work."""

import copy
import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from test_alpaca_end_of_day_api import NativeCase
from test_alpaca_lineage_build import IdentityClient, asset
from test_alpaca_live_check import bar, entry, snapshot

from libs.alpaca_lineage_build import comparison_routes as routes
from libs.alpaca_lineage_build import storage as lineage_storage
from libs.alpaca_lineage_build.comparison_routes import (
    dated_route_selector,
    dated_routes,
    historical_route,
    route_selector,
    selected_route_source,
)
from libs.alpaca_lineage_build.pipeline import run_lineage
from libs.alpaca_pricing_download import live_check
from libs.alpaca_pricing_download.contract import FIELDS, DownloadError


def receipt():
    return {
        "symbol": "NEW",
        "source_sha256": "generation",
        "identity_intervals": [{"from": "2026-10-13", "to": "2026-10-14", "security_id": "public"}],
        "identity_memberships": [
            {"security_id": "public", "member_alpaca_asset_ids": ["uuid"], "member_tickers": ["OLD", "NEW"]}
        ],
        "evidence": {
            "asset_lookups": [
                {"lookup_kind": "symbol", "lookup": "NEW", "found": True, "asset": {"id": "uuid"}},
                {"lookup_kind": "cusip", "lookup": "cusip", "found": True, "asset": {"id": "uuid"}},
            ],
            "symbol_changes": [
                {
                    "new_symbol": "NEW",
                    "old_symbol": "OLD",
                    "new_cusip": "cusip",
                    "old_cusip": "cusip",
                    "process_date": "2026-10-14",
                }
            ],
        },
    }


def retired_receipt():
    return {
        "symbol": "MID",
        "source_sha256": "generation",
        "last_observed_symbol_lookup": {
            "lookup_kind": "symbol",
            "lookup": "MID",
            "found": True,
            "outcome": "found",
            "http_status": 200,
            "asset": {"id": "uuid", "symbol": "MID", "class": "us_equity"},
        },
        "identity_memberships": [
            {
                "security_id": "public",
                "member_alpaca_asset_ids": ["uuid"],
                "member_tickers": ["OLD", "MID", "CURRENT"],
            }
        ],
        "evidence": {
            "asset_lookups": [
                {
                    "lookup_kind": "symbol",
                    "lookup": "MID",
                    "found": False,
                    "outcome": "not_found",
                    "http_status": 404,
                    "asset": None,
                },
                {
                    "lookup_kind": "symbol",
                    "lookup": "CURRENT",
                    "found": True,
                    "outcome": "found",
                    "http_status": 200,
                    "asset": {"id": "uuid"},
                },
                {
                    "lookup_kind": "cusip",
                    "lookup": "cusip",
                    "found": True,
                    "outcome": "found",
                    "http_status": 200,
                    "asset": {"id": "uuid"},
                },
            ],
            "symbol_changes": [
                {
                    "new_symbol": "MID",
                    "old_symbol": "OLD",
                    "new_cusip": "cusip",
                    "old_cusip": "cusip",
                    "process_date": "2026-06-17",
                },
                {
                    "new_symbol": "CURRENT",
                    "old_symbol": "MID",
                    "new_cusip": "cusip",
                    "old_cusip": "cusip",
                    "process_date": "2026-11-12",
                },
            ],
        },
    }


def successor_receipt():
    value = retired_receipt()
    value["pricing_request"] = {
        "symbol": "MID",
        "history_start": "2018-01-01T00:00:00Z",
        "start": "2026-10-01T00:00:00Z",
        "end_exclusive": "2026-10-15T00:00:00Z",
        "asof": "2026-10-15",
    }
    value["identity_memberships"][0]["member_alpaca_asset_ids"].append("former")
    predecessor, successor = value["evidence"]["symbol_changes"]
    predecessor.update(old_cusip="unlike", new_cusip="earlier", process_date="2023-09-11")
    successor["process_date"] = "2026-10-15"
    value["evidence"]["asset_lookups"] = [
        {
            "lookup_kind": kind,
            "lookup": label,
            "found": True,
            "outcome": "found",
            "http_status": 200,
            "asset": {"id": "uuid", "symbol": canonical, "class": "us_equity", "status": "active"},
        }
        for kind, label, canonical in (
            ("symbol", "MID", "MID"),
            ("symbol", "CURRENT", "CURRENT"),
            ("cusip", "cusip", "CURRENT"),
        )
    ]
    return value


def inactive_receipt(symbol="FUTURE", generation="generation"):
    return {
        "symbol": symbol,
        "source_sha256": generation,
        "pricing_request": {
            "symbol": symbol,
            "history_start": "2016-01-01T00:00:00Z",
            "end_exclusive": "2026-10-15T00:00:00Z",
            "asof": "2026-10-15",
        },
        "identity_memberships": [
            {
                "security_id": "public",
                "member_alpaca_asset_ids": ["earlier", "later"],
                "member_tickers": [symbol],
            }
        ],
        "identity_intervals": [{"from": "2016-01-04", "to": "2026-10-14", "security_id": "public"}],
        "evidence": {
            "asset_lookups": [
                {
                    "lookup_kind": "symbol",
                    "lookup": symbol,
                    "found": True,
                    "asset": {"id": "later", "symbol": symbol, "status": "inactive", "class": "us_equity"},
                }
            ],
            "symbol_changes": [],
        },
    }


class ComparisonRouteTests(unittest.TestCase):
    def test_pre_split_session_uses_only_native_cusips_in_the_existing_membership(self):
        for symbol in ("FUTURE", "ANOTHER"):
            receipt = inactive_receipt(symbol)
            index = {"symbols": {symbol: {"source_sha256": "generation", "sha256": "lineage"}}}
            evidence = receipt["evidence"]
            split = {
                "action_type": "reverse_split",
                "symbol": symbol,
                "ex_date": "2024-08-19",
                "old_cusip": "old",
                "new_cusip": "new",
            }
            evidence["provider_corporate_actions"] = [split]
            for key, uuid in (("old", "earlier"), ("new", "later")):
                evidence["asset_lookups"].append(
                    {
                        "lookup_kind": "cusip",
                        "lookup": key,
                        "found": True,
                        "outcome": "found",
                        "http_status": 200,
                        "asset": {"class": "us_equity", "id": uuid, "symbol": symbol},
                    }
                )

            def mapping(value, day="2016-01-04", asof="2026-10-17"):
                with patch.object(lineage_storage, "read_receipt", return_value=value) as read:
                    route = route_selector(None, index)(symbol, day, "generation", asof)
                    read.assert_called_once()
                return (route["asof"], route["asset_id"]) if route else None

            prior = ("2026-10-15", "later")
            self.assertEqual(mapping(receipt), ("2024-08-16", "earlier"))
            self.assertEqual(mapping(receipt, "2024-08-19"), prior)
            self.assertEqual(mapping(receipt, "2024-08-16"), prior)
            self.assertIsNone(mapping(receipt, "2024-08-16", asof=prior[0]))
            self.assertIsNone(mapping(receipt, asof="2026-10-14"))
            self.check_same_cutoff_split(symbol, receipt, index)
            active = copy.deepcopy(receipt)
            active["evidence"]["asset_lookups"][0]["asset"]["status"] = "active"
            self.assertEqual(mapping(active), ("2024-08-16", "earlier"))
            self.assertIsNone(mapping(active, "2024-08-19"))
            self.check_same_cutoff_split(symbol, active, index)
            for case in ("absent", "other", "competing", "different", "unrelated", "overlay", "duplicate"):
                with self.subTest(symbol=symbol, case=case):
                    value = copy.deepcopy(receipt)
                    facts = value["evidence"]
                    lookups = facts["asset_lookups"]
                    if case == "absent":
                        lookups.pop()
                    elif case == "other":
                        lookups[-2]["asset"]["id"] = "unbound"
                    elif case == "competing":
                        value["identity_memberships"].append(
                            {
                                "member_alpaca_asset_ids": ["earlier"],
                                "security_id": "competitor",
                                "member_tickers": [],
                            }
                        )
                    elif case == "different":
                        lookups[-1]["asset"]["id"] = "another"
                    elif case == "unrelated":
                        lookups[-2]["asset"]["symbol"] = "OTHER"
                    elif case == "overlay":
                        facts["corporate_actions"] = facts["provider_corporate_actions"]
                        facts["provider_corporate_actions"] = []
                    else:
                        lookups.append(lookups[-1])
                    self.assertEqual(mapping(value), prior)
                    self.assertIsNone(mapping(value, asof=prior[0]))
                    lookups[0]["asset"]["status"] = "active"
                    self.assertIsNone(mapping(value))
                    self.assertIsNone(mapping(value, asof=prior[0]))

    def check_same_cutoff_split(self, symbol, receipt, index):
        selected = entry(symbol)
        selected["source_sha256"] = "generation"
        first = bar("2016-01-04", t="2016-01-04T05:00:00Z")
        selected["first_all"] = [str(first[key]) for key in FIELDS]
        for supplied in (True, False):
            requests = []

            def get_page(params):
                self.assertEqual(params["symbols"], symbol)
                self.assertEqual(params["adjustment"], "all")
                key = (params["start"][:10], params["asof"])
                self.assertNotIn(key, requests)
                requests.append(key)
                if key == ("2026-10-14", selected["asof"]):
                    return {"bars": {symbol: [bar()]}}
                if key == ("2016-01-04", "2024-08-16") and supplied:
                    return {"bars": {symbol: [first]}}
                return {"bars": {}}

            with (
                self.subTest(symbol=symbol, supplied=supplied),
                patch.object(lineage_storage, "read_receipt", return_value=receipt) as read,
                patch.object(Path, "open", side_effect=AssertionError("historical payload read")),
                patch.object(live_check, "compare_history", wraps=live_check.compare_history) as compare,
            ):
                result = live_check.verify(
                    snapshot(selected), get_page, missing_route=routes.missing_summary_route(None, index)
                )
                self.assertEqual(
                    requests,
                    [
                        ("2016-01-04", selected["asof"]),
                        ("2026-10-14", selected["asof"]),
                        ("2016-01-04", "2024-08-16"),
                    ],
                )
                read.assert_called_once()
                self.assertEqual(result["complete"], supplied)
                self.assertEqual(result["matched"], [symbol] if supplied else [])
                self.assertEqual(compare.call_count, int(supplied))

    def test_missing_inactive_observation_requires_the_original_mapping_and_one_accepted_owner(self):
        index = {"symbols": {"FUTURE": {"source_sha256": "generation", "sha256": "lineage"}}}
        receipt = inactive_receipt()
        select = route_selector(None, index)
        with patch.object(lineage_storage, "read_receipt", return_value=receipt) as read:
            self.assertIsNone(select("FUTURE", "2016-01-04", "other", "2026-10-17"))
            read.assert_not_called()
            for day in ("2016-01-04", "2026-10-14"):
                self.assertEqual(
                    select("FUTURE", day, "generation", "2026-10-17"),
                    {
                        "symbol": "FUTURE",
                        "owner": "public",
                        "asset_id": "later",
                        "lineage_generation": "lineage",
                        "asof": "2026-10-15",
                    },
                )
            for day, mapping in (
                ("2016-01-03", "2026-10-17"),
                ("2026-10-15", "2026-10-17"),
                ("2016-01-04", "2026-10-15"),
                ("2016-01-04", "2026-10-14"),
            ):
                self.assertIsNone(select("FUTURE", day, "generation", mapping))
            read.assert_called_once()

        for change in ("active", "foreign", "competing", "unassigned", "renamed", "pinned"):
            value = inactive_receipt()
            current = value["evidence"]["asset_lookups"][0]["asset"]
            if change == "active":
                current["status"] = "active"
            elif change == "foreign":
                current["id"] = "other"
            elif change == "competing":
                value["identity_intervals"].append({**value["identity_intervals"][0], "security_id": "other"})
            elif change == "unassigned":
                value["identity_intervals"].clear()
            elif change == "renamed":
                value["evidence"]["symbol_changes"].append(
                    {"old_symbol": "FUTURE", "new_symbol": "NEXT", "process_date": "2026-09-01"}
                )
            else:
                value["pricing_request"]["asof"] = "2025-10-15"
            with self.subTest(change=change), patch.object(lineage_storage, "read_receipt", return_value=value):
                self.assertIsNone(
                    route_selector(None, index)("FUTURE", "2016-01-04", "generation", "2026-10-17")
                )

    def test_old_source_missing_first_uses_successor_at_original_mapping_with_literal_prices(self):
        first = bar("2019-06-03")
        value = successor_receipt()
        generation = value["source_sha256"]
        member = {**entry("MID"), "first_all": [str(first[k]) for k in FIELDS], "source_sha256": generation}
        index = {"symbols": {"MID": {"source_sha256": generation, "sha256": "lineage"}}}
        select = route_selector(None, index)
        calls = []

        def fetch(params):
            key = (params["symbols"], params["start"][:10], params["asof"], params["adjustment"])
            self.assertNotIn(key, calls)
            calls.append(key)
            rows = {
                ("MID", "2019-06-03", "2026-10-15", "all"): [],
                ("MID", "2026-10-14", "2026-10-15", "all"): [bar()],
                ("CURRENT", "2019-06-03", "2026-10-15", "all"): [first],
            }[key]
            return {"bars": {params["symbols"]: rows}}

        def missing(source, day):
            return select(source["symbol"], day, source["source_sha256"], source["asof"])

        with patch.object(lineage_storage, "read_receipt", return_value=value) as read:
            result = live_check.verify(snapshot(member), fetch, missing_route=missing)
        self.assertEqual(result["matched"], ["MID"])
        self.assertEqual(len(calls), 3)
        read.assert_called_once_with(None, "MID", index)
        self.assertEqual(
            result["mapped_endpoints"],
            [
                {
                    "symbol": "MID",
                    "mapped_symbol": "CURRENT",
                    "asof": "2026-10-15",
                    "owner": "public",
                    "asset_id": "uuid",
                    "lineage_generation": "lineage",
                    "endpoint": "first",
                    "session": "2019-06-03",
                }
            ],
        )

    def test_successor_is_bound_to_source_span_mapping_generations_and_next_rename(self):
        value = successor_receipt()
        request = value["pricing_request"]
        request.update(asof="2026-10-19", end_exclusive="2026-10-19T00:00:00Z")
        change = {
            **value["evidence"]["symbol_changes"][-1],
            "old_symbol": "CURRENT",
            "new_symbol": "LATER",
            "process_date": "2026-10-20",
        }
        value["evidence"]["symbol_changes"].append(change)
        index = {"symbols": {"MID": {"source_sha256": "generation", "sha256": "lineage"}}}
        select = route_selector(None, index)
        with (
            patch.object(lineage_storage, "read_receipt", return_value=value) as read,
            patch(
                "libs.alpaca_lineage_build.comparison_routes._successor_scope", wraps=routes._successor_scope
            ) as scope,
        ):
            self.assertIsNone(select("MID", "2019-06-03", "other", request["asof"]))
            read.assert_not_called()
            for day in ("2019-06-03", "2026-10-14"):
                self.assertEqual(select("MID", day, "generation", request["asof"])["asof"], "2026-10-19")
            self.assertEqual(scope.call_count, 1, "the same receipt and mapping selected its successor twice")
            for day, mapping in (
                ("2017-10-03", "2026-10-19"),
                ("2026-10-15", "2026-10-19"),
                ("2019-06-03", "2026-10-14"),
                ("2019-06-03", "2026-10-20"),
            ):
                self.assertIsNone(select("MID", day, "generation", mapping))
            read.assert_called_once()
        request.update(asof="2026-10-20", end_exclusive="2026-10-20T00:00:00Z")
        for old, new in (("CURRENT", "LATER"), ("ANOTHER", "MID"), ("ANOTHER", "CURRENT")):
            with self.subTest(later=(old, new)):
                change.update(old_symbol=old, new_symbol=new)
                select = route_selector(None, index)
                with patch.object(lineage_storage, "read_receipt", return_value=value):
                    self.assertIsNone(select("MID", "2019-06-03", "generation", request["asof"]))

    def test_successor_requires_unique_owner_and_corroborated_exact_identifier_lookups(self):
        mutations = {
            "unlike rename": lambda value: value["evidence"]["symbol_changes"][-1].update(new_cusip="other"),
            "two outgoing renames": lambda value: value["evidence"]["symbol_changes"].append(
                {**value["evidence"]["symbol_changes"][-1], "new_symbol": "ANOTHER"}
            ),
            "missing old lookup": lambda value: value["evidence"]["asset_lookups"].pop(0),
            "failed successor lookup": lambda value: value["evidence"]["asset_lookups"][1].update(found=False),
            "foreign exact successor": lambda value: value["evidence"]["asset_lookups"][1]["asset"].update(
                id="other"
            ),
            "foreign cusip": lambda value: value["evidence"]["asset_lookups"][2]["asset"].update(id="other"),
            "cusip still names old ticker": lambda value: value["evidence"]["asset_lookups"][2]["asset"].update(
                symbol="MID"
            ),
            "missing successor membership": lambda value: value["identity_memberships"][0][
                "member_tickers"
            ].remove("CURRENT"),
            "reused successor": lambda value: value["identity_memberships"].append(
                {"security_id": "other", "member_alpaca_asset_ids": ["foreign"], "member_tickers": ["CURRENT"]}
            ),
            "earlier foreign occupation of successor": lambda value: value["evidence"]["symbol_changes"].append(
                {**value["evidence"]["symbol_changes"][0], "old_symbol": "CURRENT", "new_symbol": "OTHER"}
            ),
            "changed receipt generation": lambda value: value.update(source_sha256="stale"),
            "mapping outside published coverage": lambda value: value["pricing_request"].update(
                end_exclusive="2026-10-14T00:00:00Z"
            ),
            "source mapping differs": lambda value: value["pricing_request"].update(asof="2026-10-14"),
        }
        for reason, mutate in mutations.items():
            with self.subTest(reason=reason):
                value = successor_receipt()
                mutate(value)
                index = {"symbols": {"MID": {"source_sha256": "generation", "sha256": "lineage"}}}
                with patch.object(lineage_storage, "read_receipt", return_value=value):
                    self.assertIsNone(
                        route_selector(None, index)("MID", "2019-06-03", "generation", "2026-10-15")
                    )

    def test_changed_lineage_selector_at_same_pricing_generation_reselects_missing_route(self):
        first = successor_receipt()
        changed = copy.deepcopy(first)
        changed["evidence"]["symbol_changes"][-1]["new_cusip"] = "foreign"
        index = {"symbols": {"MID": {"source_sha256": "generation", "sha256": "initial-lineage"}}}
        select = route_selector(None, index)
        with patch.object(lineage_storage, "read_receipt", side_effect=[first, changed]) as read:
            route = select("MID", "2019-06-03", "generation", "2026-10-15")
            self.assertEqual(route["lineage_generation"], "initial-lineage")
            index["symbols"]["MID"] = {**index["symbols"]["MID"], "sha256": "changed-lineage"}
            self.assertIsNone(select("MID", "2019-06-03", "generation", "2026-10-15"))
            self.assertEqual(read.call_count, 2)

    def test_closed_scope_survives_only_a_mapping_preserving_pricing_descendant(self):
        symbol = "REUSED"
        old, new, lineage = ("a" * 64, "c" * 64, "d" * 64)
        old_request = {
            "symbol": symbol,
            "feed": "sip",
            "currency": "USD",
            "timeframe": "1Day",
            "asof": "2026-10-14",
            "end_exclusive": "2026-10-14T00:00:00Z",
        }
        older = bar("2025-05-01")
        baseline = snapshot(entry(symbol))
        member = baseline["entries"][0]
        member.update(first_all=[str(older[key]) for key in FIELDS], source_sha256=new)
        scope = {
            "symbol": symbol,
            "owner": "former",
            "asset_id": "retired-uuid",
            "start": "2025-04-02",
            "end_exclusive": "2025-05-02",
            "asof": "2025-05-01",
        }
        indexed = {
            "source_sha256": old,
            "sha256": lineage,
            "projection": {
                "pricing_request": old_request,
                "acquisition_evidence_sha256": "e" * 64,
                "historical_price_routes": [scope],
            },
        }
        index = {"symbols": {symbol: indexed}}
        current = {
            "symbol": symbol,
            "latest_request": {**old_request, "asof": member["asof"], "end_exclusive": member["end_exclusive"]},
            "acquisition_evidence_sha256": "e" * 64,
            "history_changes": [{"source_sha256": old, "changed_from": scope["end_exclusive"]}],
        }
        load = selected_route_source(None, sources={symbol: current}, generations={symbol: new})
        planned = dated_routes(index, [member], select_source=load)
        self.assertEqual(planned, {symbol: ({**scope, "lineage_generation": lineage},)})
        self.assertEqual(dated_route_selector(index)(symbol, new, current), planned[symbol])
        calls = []

        def page(params):
            key = params["symbols"], params["start"][:10], params["asof"], params["adjustment"]
            self.assertNotIn(key, calls, "a selected request was repeated")
            calls.append(key)
            observation = {
                (symbol, "2025-05-01", scope["asof"], "all"): older,
                (symbol, "2026-10-14", member["asof"], "all"): bar(),
            }[key]
            return {"bars": {symbol: [observation]}}

        with patch.object(live_check, "compare_history", wraps=live_check.compare_history) as compare:
            result = live_check.verify(baseline, page, dated_routes=planned)
        self.assertEqual(result["matched"], [symbol])
        self.assertEqual(len(calls), 2)
        self.assertEqual(compare.call_count, 1)
        self.assertEqual(result["mapped_endpoints"][0]["lineage_generation"], lineage)

        from libs.alpaca_cli import main

        def select_pricing(store, symbols, *, selections):
            self.assertEqual(symbols, [symbol])
            selections[symbol] = current
            return {symbol: new}

        calls.clear()
        output = io.StringIO()
        with (
            tempfile.TemporaryDirectory() as directory,
            patch(
                "libs.alpaca_pricing_download.check_summary.read_snapshot",
                return_value={**baseline, "token": ("epoch", 1)},
            ),
            patch("libs.alpaca_pricing_download.check_summary.assert_current"),
            patch("libs.alpaca_lineage_build.registration.command_policy") as policy,
            patch(
                "libs.alpaca_pricing_download.append.select_source_generations", side_effect=select_pricing
            ) as read,
            patch("libs.alpaca_cli.clients") as clients,
            redirect_stderr(io.StringIO()),
            redirect_stdout(output),
        ):
            policy.return_value.index, policy.return_value.work = index, {}
            clients.return_value = (unittest.mock.Mock(), unittest.mock.Mock())
            clients.return_value[0]._get.side_effect = page
            self.assertEqual(
                main(["pricing", "check", "--store", str(Path(directory) / "store"), "--symbol", symbol]), 0
            )
            self.assertEqual(read.call_count, 1)
        self.assertEqual(json.loads(output.getvalue())["matched"], [symbol])
        self.assertEqual(len(calls), 2)

        def forbidden(*args):
            self.fail("unexpected source read")

        self.assertEqual(
            dated_routes(index, [{**member, "source_sha256": old}], select_source=forbidden), planned
        )
        self.assertEqual(
            dated_routes(index, [{**member, "first_all": member["last_all"]}], select_source=forbidden), {}
        )
        for rejection, changed in (
            (
                "changed inside scope",
                {"history_changes": [{"source_sha256": old, "changed_from": "2025-05-01"}]},
            ),
            ("unknown ancestor", {"history_changes": [{"source_sha256": "f" * 64, "changed_from": None}]}),
            ("different acquisition mapping", {"acquisition_evidence_sha256": "f" * 64}),
            ("unbound acquisition mapping", {"acquisition_evidence_sha256": None}),
            ("changed provider symbol", {"latest_request": {**current["latest_request"], "symbol": "FOREIGN"}}),
            ("new pinned mapping", {"latest_request": {**current["latest_request"], "asof": "2025-05-01"}}),
        ):
            with self.subTest(rejection=rejection):
                self.assertEqual(dated_route_selector(index)(symbol, new, {**current, **changed}), ())
        for invalid in ("invalidate_pricing", "refresh_metadata"):
            with self.subTest(invalid=invalid):
                work = {symbol: {invalid: True}}
                invalidated = selected_route_source(None, work=work)
                self.assertEqual(dated_routes(index, [member], select_source=invalidated), {})
                self.assertEqual(dated_route_selector(index, work=work)(symbol, new, current), ())
        with self.assertRaisesRegex(DownloadError, "pricing generation changed"):
            dated_routes(index, [{**member, "source_sha256": "f" * 64}], select_source=load)

        contested = {**scope, "owner": "competitor", "asset_id": "other-uuid"}
        indexed["projection"]["historical_price_routes"].append(contested)
        conflicting = dated_routes(index, [member], select_source=load)
        rejected = live_check.verify(baseline, forbidden, dated_routes=conflicting)
        self.assertEqual(
            rejected["failures"],
            [{"symbols": [symbol], "reason": f"{symbol}: ambiguous dated pricing comparison route"}],
        )
        contested["end_exclusive"] = "2025-05-03"
        self.assertEqual(dated_routes(index, [member], select_source=load), {})

    def test_stale_route_source_is_read_once_and_only_for_the_requested_symbol(self):
        source = {"symbol": "FUTURE"}

        def read_selected(store, symbols, *, selections):
            self.assertEqual((store, symbols), ("store", ["FUTURE"]))
            selections["FUTURE"] = source
            return {"FUTURE": "selected-generation"}

        with patch(
            "libs.alpaca_pricing_download.append.select_source_generations", side_effect=read_selected
        ) as read:
            select = selected_route_source("store")
            self.assertIs(select("FUTURE", "selected-generation"), source)
            self.assertIs(select("FUTURE", "selected-generation"), source)
            with self.assertRaisesRegex(DownloadError, "pricing generation changed"):
                select("FUTURE", "stale-generation")
        self.assertEqual(read.call_count, 1)

    def test_same_ticker_uses_dated_mapping_before_request_and_keeps_one_latest_change(self):
        newest = entry("REUSED")
        oldest = bar("2025-04-02")
        prior = bar("2025-05-01")
        latest = bar("2026-10-14", v=555)
        selected = snapshot(newest)
        selected["entries"][0].update(
            source_sha256="a" * 64,
            first_all=[str(oldest[key]) for key in FIELDS],
            tail_all=[[str(row[key]) for key in FIELDS] for row in (oldest, prior, bar())],
        )
        index = {
            "symbols": {
                "REUSED": {
                    "sha256": "b" * 64,
                    "source_sha256": "a" * 64,
                    "projection": {
                        "historical_price_routes": [
                            {
                                "symbol": "REUSED",
                                "owner": "former",
                                "asset_id": "former-uuid",
                                "start": "2025-04-02",
                                "end_exclusive": "2025-05-02",
                                "asof": "2025-05-01",
                            }
                        ]
                    },
                }
            }
        }
        planned = dated_routes(index, selected["entries"])
        self.assertEqual(dated_routes(index, [{**selected["entries"][0], "source_sha256": "c" * 64}]), {})
        requests = []

        def get_page(params):
            request = (params["start"][:10], params["end"][:10], params["asof"], params["adjustment"])
            requests.append(request)
            # The provider has a bar for these dates under both occupations.
            # A default-current request must never be made for an older date.
            value = {
                ("2025-04-02", "2025-04-03", "2025-05-01", "all"): oldest,
                ("2025-05-01", "2025-05-02", "2025-05-01", "all"): prior,
                ("2026-10-14", "2026-10-14", "2026-10-15", "all"): latest,
            }[request]
            return {"bars": {"REUSED": [value]}}

        with patch.object(live_check, "compare_history", wraps=live_check.compare_history) as compare:
            result = live_check.verify(selected, get_page, dated_routes=planned)
        self.assertTrue(result["complete"], result)
        self.assertEqual(result["comparisons"]["REUSED"]["decision"], "latest_session")
        self.assertEqual({r["session"] for r in result["mapped_endpoints"]}, {"2025-04-02", "2025-05-01"})
        self.assertTrue(
            all(r["planned"] and r["lineage_generation"] == "b" * 64 for r in result["mapped_endpoints"])
        )
        self.assertEqual(compare.call_count, 1)
        self.assertEqual(len(requests), 3)

    def test_route_consumes_dated_positive_owner_and_current_generation(self):
        value = receipt()
        self.assertEqual(
            historical_route(value, "2026-10-13", "generation"),
            {"symbol": "OLD", "asof": "2026-10-13", "owner": "public", "asset_id": "uuid"},
        )
        self.assertIsNone(historical_route(value, "2026-10-14", "generation"))
        self.assertIsNone(historical_route(value, "2026-10-13", "changed"))

    def test_competing_dated_scopes_block_only_their_source_before_provider_requests(self):
        first = {"symbol": "NEW", "start": "2026-10-14", "end_exclusive": "2026-10-15", "asof": "2026-10-14"}
        second = {**first, "asof": "2026-10-13"}

        def get_page(params):
            self.assertEqual(params["symbols"], "PEER")
            return {"bars": {"PEER": [bar()]}}

        result = live_check.verify(
            snapshot(entry("NEW"), entry("PEER")), get_page, dated_routes={"NEW": (first, second)}
        )
        self.assertEqual(result["matched"], ["PEER"])
        self.assertEqual(result["stats"]["failed"], 1)
        self.assertEqual(result["failures"][0]["symbols"], ["NEW"])

    def test_retired_source_uses_unambiguous_membership_and_cusip_bound_route(self):
        self.assertEqual(
            historical_route(retired_receipt(), "2025-01-23", "generation"),
            {"symbol": "OLD", "asof": "2025-01-23", "owner": "public", "asset_id": "uuid"},
        )

    def test_retired_source_rejects_ambiguous_membership_or_identifier_evidence(self):
        for change in (
            "unconfirmed_absence",
            "missing_held_lookup",
            "malformed_held_lookup",
            "foreign_held_lookup",
            "competing_owner",
            "foreign_cusip",
            "conflicting_chain",
        ):
            value = retired_receipt()
            if change == "unconfirmed_absence":
                value["evidence"]["asset_lookups"][0].pop("http_status")
            elif change == "missing_held_lookup":
                value.pop("last_observed_symbol_lookup")
            elif change == "malformed_held_lookup":
                value["last_observed_symbol_lookup"] = "invalid"
            elif change == "foreign_held_lookup":
                value["last_observed_symbol_lookup"]["asset"]["id"] = "foreign"
            elif change == "competing_owner":
                value["identity_memberships"].append(
                    {
                        "security_id": "competitor",
                        "member_alpaca_asset_ids": ["uuid"],
                        "member_tickers": ["MID"],
                    }
                )
            elif change == "foreign_cusip":
                value["evidence"]["asset_lookups"][2]["asset"]["id"] = "foreign"
            else:
                value["symbol"] = "CURRENT"
                value["identity_memberships"][0]["member_alpaca_asset_ids"].append("other")
                value["evidence"]["symbol_changes"][1]["new_cusip"] = "other-cusip"
                value["evidence"]["symbol_changes"][1]["old_cusip"] = "other-cusip"
                value["evidence"]["asset_lookups"].append(
                    {
                        "lookup_kind": "cusip",
                        "lookup": "other-cusip",
                        "found": True,
                        "asset": {"id": "other"},
                    }
                )
            with self.subTest(change=change):
                self.assertIsNone(historical_route(value, "2025-01-23", "generation"))

    def test_unknown_foreign_competing_or_unlike_evidence_cannot_select_route(self):
        for change in ("unknown", "foreign", "competing", "unlike"):
            value = receipt()
            if change == "unknown":
                value["identity_memberships"] = []
            if change == "foreign":
                value["identity_memberships"][0]["member_alpaca_asset_ids"] = ["foreign"]
            if change == "competing":
                value["evidence"]["symbol_changes"].append(copy.deepcopy(value["evidence"]["symbol_changes"][0]))
            if change == "unlike":
                value["evidence"]["symbol_changes"][0]["old_cusip"] = "different"
            with self.subTest(change=change):
                self.assertIsNone(historical_route(value, "2026-10-13", "generation"))

    def test_later_reuse_of_predecessor_label_cannot_redirect_old_owner(self):
        value = receipt()
        value["evidence"]["symbol_changes"].append(
            {
                "new_symbol": "OLD",
                "old_symbol": "FOREIGN",
                "old_cusip": "foreign",
                "new_cusip": "foreign",
                "process_date": "2026-10-15",
            }
        )
        value["identity_intervals"] = []  # Request routing does not allocate rows.
        self.assertEqual(historical_route(value, "2026-10-13", "generation")["symbol"], "OLD")

    def test_missing_first_consumes_alternate_mapping_and_retained_tail_once(self):
        tail_days = (
            "2026-10-01",
            "2026-10-02",
            "2026-10-05",
            "2026-10-06",
            "2026-10-07",
            "2026-10-08",
            "2026-10-09",
            "2026-10-12",
            "2026-10-13",
            "2026-10-14",
        )
        selected = entry("MID")
        first_bar = bar("2025-01-23", t="2025-01-23T05:00:00Z")
        selected["first_all"] = [str(first_bar[key]) for key in FIELDS]
        selected["tail_all"] = [[str(bar(day)[key]) for key in FIELDS] for day in tail_days]
        selected["last_all"] = selected["tail_all"][-1]
        selected_snapshot = snapshot(selected)
        selected_snapshot["entries"][0]["tail_all"] = copy.deepcopy(selected["tail_all"])
        calls, routes = [], []

        def get_page(params):
            key = params["symbols"], params["start"][:10], params["end"][:10], params["asof"]
            self.assertNotIn(key, calls, "completed request repeated")
            calls.append(key)
            if params["symbols"] == "OLD":
                return {"bars": {"OLD": [first_bar]}}
            return {
                "bars": {} if params["start"][:10] == "2025-01-23" else {"MID": [bar(day) for day in tail_days]}
            }

        def route(value, day):
            routes.append(day)
            result = historical_route(retired_receipt(), day, "generation")
            if result is not None:
                result["lineage_generation"] = "lineage-generation"
            return result

        with patch.object(live_check, "compare_history", wraps=live_check.compare_history) as compare:
            result = live_check.verify(selected_snapshot, get_page, missing_route=route)
        self.assertTrue(result["complete"], result)
        self.assertEqual(result["matched"], ["MID"])
        self.assertEqual(routes, ["2025-01-23"])
        self.assertEqual(
            calls,
            [
                ("MID", "2025-01-23", "2025-01-24", "2026-10-15"),
                ("MID", "2026-10-01", "2026-10-14", "2026-10-15"),
                ("OLD", "2025-01-23", "2025-01-24", "2025-01-23"),
            ],
        )
        self.assertEqual(compare.call_count, 1)
        self.assertEqual(
            result["mapped_endpoints"],
            [
                {
                    "symbol": "MID",
                    "endpoint": "first",
                    "session": "2025-01-23",
                    "mapped_symbol": "OLD",
                    "asof": "2025-01-23",
                    "owner": "public",
                    "asset_id": "uuid",
                    "lineage_generation": "lineage-generation",
                }
            ],
        )

    def test_missing_mapped_endpoint_preserves_incomplete_result_without_retry(self):
        calls = []

        def get_page(params):
            calls.append(params["symbols"])
            return {"bars": {}}

        result = live_check.verify(
            snapshot(entry("NEW")), get_page, missing_route=lambda entry, day: {"symbol": "OLD", "asof": day}
        )
        self.assertFalse(result["complete"])
        self.assertEqual(result["missing"], ["NEW"])
        self.assertEqual(calls, ["NEW", "OLD"])
        self.assertEqual(result["comparisons"], {})

    def test_route_failure_retains_completed_independent_peer(self):
        def get_page(params):
            return {"bars": {"PEER": [bar()]}} if "PEER" in params["symbols"] else {"bars": {}}

        def broken(entry, day):
            raise RuntimeError("selected lineage unavailable")

        result = live_check.verify(snapshot(entry("NEW"), entry("PEER")), get_page, missing_route=broken)
        self.assertEqual(result["matched"], ["PEER"])
        self.assertEqual(result["stats"]["failed"], 1)
        self.assertFalse(result["complete"])

    def test_completed_comparison_never_requests_or_resolves_an_alternative(self):
        def forbidden(*args):
            raise AssertionError("accepted endpoint revisited")

        result = live_check.verify(
            snapshot(entry("NEW")), lambda p: {"bars": {"NEW": [bar()]}}, missing_route=forbidden
        )
        self.assertTrue(result["complete"])


class PublishedComparisonRouteTests(NativeCase):
    def publish_renamed_pair(self, *, old_status="active"):
        self.add_symbol("OTHER")
        current = asset("OTHER")
        old = {**current, "symbol": "TEST", "status": old_status}
        action = {
            "action_type": "name_change",
            "id": "rename",
            "process_date": "2026-10-06",
            "old_symbol": "TEST",
            "new_symbol": "OTHER",
            "old_cusip": "111111111",
            "new_cusip": "111111111",
        }
        identity = IdentityClient({"TEST": old, "OTHER": current, "111111111": current}, [action])
        result = run_lineage(self.store, ["TEST", "OTHER"], refresh=True, identity_client=identity)
        self.assertEqual(result["failed"], 0, result)
        return identity

    def test_native_renamed_receipt_supplies_route_without_assignment_or_price_reads(self):
        self.publish_renamed_pair()
        index = lineage_storage.read_index(self.root)
        value = lineage_storage.read_receipt(self.root, "OTHER", index)
        with patch.object(
            lineage_storage, "read_boundaries", side_effect=AssertionError("assignments reopened")
        ):
            route = historical_route(value, "2026-10-01", value["source_sha256"])
        self.assertIsNotNone(route, value)
        self.assertEqual(route["symbol"], "TEST")
        self.assertEqual(route["asof"], "2026-10-01")
        old = index["symbols"]["TEST"]
        route = route_selector(self.root, index)("TEST", "2026-10-01", old["source_sha256"], "2026-10-14")
        self.assertEqual(
            (route["symbol"], route["asof"], route["lineage_generation"]), ("OTHER", "2026-10-14", old["sha256"])
        )

    def test_standalone_check_and_refresh_consume_the_mapped_row_and_withhold_changed_history(self):
        from libs.alpaca_cli import main
        from libs.alpaca_lineage_build import refresh
        from libs.alpaca_lineage_build.check_summary import rebuild
        from libs.alpaca_lineage_build.universe_update import rebuild_universe
        from libs.alpaca_pricing_download.contract import timestamp
        from libs.alpaca_pricing_download.http import BarsClient

        identity = self.publish_renamed_pair()
        rebuild(self.store)
        rebuild_universe(self.store)
        client = BarsClient("test", "test")
        for command in ("check", "refresh", "changed"):
            with self.subTest(command=command):
                calls = []

                def page(params):
                    name, start, end = params["symbols"], params["start"], params["end"]
                    self.assertEqual((params["adjustment"], params["asof"]), ("all", "2026-10-14"))
                    self.assertNotIn((name, start, end), calls)
                    calls.append((name, start, end))
                    rows = [
                        row for row in self.bars if timestamp(start) <= timestamp(row["t"]) <= timestamp(end)
                    ]
                    if name == "TEST":
                        rows = [r for r in rows if r != self.bars[0]]
                    else:
                        self.assertEqual((name, rows), ("OTHER", [self.bars[0]]))
                        if command == "changed":
                            rows = [{**self.bars[0], "v": 42}]
                    return {"bars": {name: rows}}

                with patch.object(client, "_get", side_effect=page):
                    if command == "check":
                        output = io.StringIO()
                        with (
                            patch("libs.alpaca_cli.clients", return_value=(client, identity)),
                            redirect_stdout(output),
                            redirect_stderr(io.StringIO()),
                        ):
                            self.assertEqual(
                                main(["pricing", "check", "--store", str(self.store), "--symbol", "TEST"]), 0
                            )
                        self.assertEqual(json.loads(output.getvalue())["matched"], ["TEST"])
                    else:
                        with patch(
                            "libs.alpaca_pricing_download.refresh.download_pricing",
                            side_effect=AssertionError("unapproved correction"),
                        ):
                            result = refresh.refresh_existing(
                                self.store,
                                pricing_client=client,
                                identity_client=identity,
                                symbols={"TEST"},
                                end_date="2026-10-14",
                            )
                        self.assertEqual(result["complete"], command == "refresh")
                        if command == "changed":
                            self.assertIn("route-aware correction", result["check"]["failures"][0]["reason"])
                        else:
                            self.assertEqual(result["check"]["stats"]["matched"], 1)
                self.assertEqual([name for name, _, _ in calls], ["TEST", "TEST", "OTHER"])

    def test_off_summary_required_check_binds_its_recovered_observation_to_lineage(self):
        from libs.alpaca_lineage_build import refresh
        from libs.alpaca_lineage_build.check_summary import rebuild
        from libs.alpaca_lineage_build.context import accept_context
        from libs.alpaca_lineage_build.universe_update import rebuild_universe
        from libs.alpaca_lineage_build.work_contract import WorkPolicy, obligation
        from libs.alpaca_pipeline.codec import Decoder, Encoder
        from libs.alpaca_pipeline.state import export_state, import_state
        from libs.alpaca_pricing_download.contract import timestamp
        from libs.alpaca_pricing_download.http import BarsClient

        self.publish_renamed_pair(old_status="inactive")
        rebuild(self.store)
        rebuild_universe(self.store)
        context = accept_context(self.store)
        self.assertNotIn("TEST", [e["symbol"] for e in context.select_summary()["entries"]])
        index = context.select_index(self.root)
        work = {"TEST": obligation({"required_history_check": True, "end_exclusive": "2026-10-14"})}
        policy = WorkPolicy(self.store, index, work, [], "2026-10-14", context=context)
        client = BarsClient("test", "test")
        calls = []

        def page(params):
            name = params["symbols"]
            calls.append((name, params["start"], params["end"], params["asof"], params["adjustment"]))
            rows = [
                row
                for row in self.bars
                if timestamp(params["start"]) <= timestamp(row["t"]) <= timestamp(params["end"])
            ]
            if name == "TEST":
                rows = [r for r in rows if r != self.bars[0]]
            else:
                self.assertEqual((name, rows), ("OTHER", [self.bars[0]]))
            return {"bars": {name: rows}}

        with patch.object(client, "_get", side_effect=page):
            checked = refresh.refresh_required_history(
                self.store, pricing_client=client, work_policy=policy, end_date="2026-10-14", context=context
            )
        self.assertEqual(checked["checked"], ["TEST"])
        self.assertEqual([name for name, *_ in calls], ["TEST", "TEST", "OTHER"])
        self.assertTrue(all((asof, adjustment) == ("2026-10-14", "all") for *_, asof, adjustment in calls))
        selected = index["symbols"]["TEST"]
        encoder = Encoder()
        state = export_state(context, policy, encoder.encode)
        document, objects = json.loads(json.dumps([state, encoder.objects]))
        _, restored = import_state(self.store, document, Decoder(objects).decode)
        for held in (policy, restored):
            self.assertTrue(held.history_approval("TEST", selected["source_sha256"], selected))
            self.assertFalse(held.history_approval("TEST", "changed-pricing", selected))
            self.assertFalse(
                held.history_approval("TEST", selected["source_sha256"], {**selected, "sha256": "changed"})
            )
            self.assertEqual(held.approved_history_generation("TEST", selected), selected["source_sha256"])
        with patch.object(client, "_get", side_effect=AssertionError("completed check repeated")):
            refresh.refresh_required_history(
                self.store, pricing_client=client, work_policy=policy, end_date="2026-10-14", context=context
            )

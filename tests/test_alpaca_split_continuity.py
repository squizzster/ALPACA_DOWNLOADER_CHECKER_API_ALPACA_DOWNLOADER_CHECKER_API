"""Dated sources, successor share units and subsequent closed-prefix reuse."""

from copy import deepcopy
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from test_alpaca_carried_rename import bar as daily_bar

from libs.alpaca_lineage_build import dated_price_publication as lineage
from libs.alpaca_lineage_build import rename_split_basis as source
from libs.alpaca_lineage_build.contract import RecoveryRequired
from libs.alpaca_pricing_download import dated_publication as pricing
from libs.alpaca_pricing_download import split_continuity
from libs.alpaca_pricing_download.contract import ADJUSTMENTS
from libs.alpaca_pricing_download.dated_rename import UnsupportedInterval
from libs.alpaca_pricing_download.rename_split_basis import scaled

DAYS = [f"2026-03-{d}" for d in (16, 17, 18, 19, 20, 23, 24, 25, 26, 27, 30, 31)]
PID = "1" * 64
CUT = DAYS[2]


def bar(day, label, price, traded):
    item = daily_bar(day, label, price, traded)
    item["timestamp"] = day + "T04:00:00Z"
    if not traded:
        item["vwap"] = "0"
    return item


def rename(old, new, day):
    return dict(
        id=old,
        action_type="name_change",
        old_symbol=old,
        new_symbol=new,
        old_cusip="123456789",
        new_cusip="123456789",
        process_date=day,
    )


def split(symbol, day, factor):
    return dict(
        id="split-" + symbol,
        action_type="reverse_split",
        symbol=symbol,
        old_rate=factor,
        new_rate=1,
        ex_date=day,
    )


def span(symbol, start, end):
    return dict(ticker=symbol, first_session=DAYS[start], last_session=DAYS[end])


def fixture(old="EARLY", new="LATER"):
    views = {}
    for mode in ADJUSTMENTS:
        rows = [bar(day, old if day < CUT else new, "2", True) for day in DAYS[:5]]
        if mode == "all" or "split" in mode:
            rows[2:] = [scaled(r, Decimal(4)) for r in rows[2:]]
        views[mode] = {"bars": rows}
    return dict(
        views=views,
        actions=[rename(old, new, CUT), split(new, DAYS[9], 4)],
        switches={CUT: [old, new]},
        ranges=[span(old, 0, 1), span(new, 2, -1)],
    )


def assignments(owner, label, start, end):
    segment = {
        "from": DAYS[start],
        "to": DAYS[end],
        "historical_symbol": label,
        "observation_selection": "selected",
        "security_identity": {"security_id": owner},
    }
    return [(mode, None, dict(segment)) for mode in ADJUSTMENTS]


class ContinuityTests(TestCase):
    def test_delayed_processing_requires_independent_same_issue_arrival(self):
        inputs = fixture()
        inputs["actions"][0]["process_date"] = DAYS[5]
        unit = dict(
            action_type="unit_split",
            old_symbol="PACKAGE",
            new_symbol="LATER",
            new_cusip="123456789",
            effective_date=CUT,
        )
        inputs["actions"].append(unit)
        self.assertEqual(split_continuity.assess(inputs, CUT)[0]["all"][DAYS[0]]["close"], "8")
        unit["new_cusip"] = "987654321"
        with self.assertRaises(UnsupportedInterval):
            split_continuity.assess(inputs, CUT)

    def test_terminal_ticker_change_requires_the_next_session_and_linked_cusip(self):
        inputs = fixture()
        inputs["ranges"][1]["last_session"] = DAYS[10]
        inputs["actions"][1].update(old_rate=2, new_cusip="987654321")
        event = split("LATER", DAYS[11], 2)
        event.update(new_symbol="FURTHER", old_cusip="987654321")
        inputs["actions"].append(event)
        self.assertEqual(split_continuity.assess(inputs, CUT)[1]["basis_action_scope"]["through"], DAYS[11])
        event["old_cusip"] = "111111111"
        with self.assertRaises(UnsupportedInterval):
            split_continuity.assess(inputs, CUT)

    def test_large_intraday_reversal_on_continuous_adjusted_open_is_preserved(self):
        inputs = fixture()
        for m, view in inputs["views"].items():
            opening = "2" if m == "all" or "split" in m else "0.5"
            view["bars"][2].update(open=opening, low=opening)
        with self.assertRaisesRegex(UnsupportedInterval, "opening already supports"):
            split_continuity.assess(inputs, CUT)

    def test_all_views_selected_once_without_provider_or_research(self):
        expected = fixture("FIRST", "NEXT")
        security = SimpleNamespace(public_id=PID, first_session=date.fromisoformat(DAYS[0]))
        evidence = dict(provider_corporate_actions=expected["actions"], corporate_actions=[{"id": "unusable"}])
        group = SimpleNamespace(
            _selected_receipts={"FIRST": {"evidence": evidence}},
            _assignments={"FIRST": assignments(PID, "FIRST", 0, 1), "NEXT": assignments(PID, "NEXT", 2, -1)},
            dated_acquisition_inputs=Mock(return_value=expected["views"]),
        )

        def select():
            return source.inputs(group, security, CUT, expected["ranges"], continuity=True)

        with (
            patch("gzip.open", side_effect=AssertionError("reopened history")),
            patch(
                "libs.alpaca_pricing_download.http.BarsClient.fetch", side_effect=AssertionError("live request")
            ),
        ):
            inputs = select()
            self.assertEqual(inputs, expected)
            result, info = split_continuity.assess(inputs, CUT)
            self.assertEqual(info["basis_action_scope"], dict(symbols=["FIRST", "NEXT"], through=DAYS[9]))
            for mode in ADJUSTMENTS:
                self.assertEqual(list(result[mode]), DAYS[:2])
                row = result[mode][DAYS[0]]
                self.assertEqual(row["tickers"], ["FIRST"])
                self.assertEqual(
                    (row["close"], row["volume"]),
                    ("8", "20") if mode == "all" or "split" in mode else ("2", "80"),
                )
        group._assignments["ALSO"] = assignments("peer", "NEXT", 5, 9)
        with self.assertRaisesRegex(UnsupportedInterval, "another selected raw"):
            select()
        group._assignments["ALSO"] = assignments(PID, "NEXT", 2, 3)
        with self.assertRaisesRegex(UnsupportedInterval, "competing"):
            select()
        group._assignments["ALSO"] = group._assignments["NEXT"][:1]
        group._assignments["NEXT"] = group._assignments["NEXT"][1:]
        with self.assertRaisesRegex(UnsupportedInterval, "single contributor"):
            select()
        group._assignments = {"FIRST": assignments(PID, "FIRST", 0, -1)}
        with self.assertRaisesRegex(UnsupportedInterval, "does not change"):
            select()
        evidence.pop("provider_corporate_actions")
        evidence["event_supplements"] = [{"id": "foreign"}]
        with self.assertRaises(RecoveryRequired):
            select()
        group.dated_acquisition_inputs.assert_called_once_with(
            PID, security.first_session, CUT, expected["ranges"], same_label=False
        )

    def test_two_changes_use_only_the_splits_after_each_session_and_preserve_zero_activity(self):
        inputs = fixture()
        inputs.update(
            ranges=[span("EARLY", 0, 1), span("MID", 2, 4), span("LATER", 5, -1)],
            switches={CUT: ["EARLY", "MID"], DAYS[5]: ["MID", "LATER"]},
            actions=[
                rename("EARLY", "MID", CUT),
                split("MID", DAYS[3], 3),
                rename("MID", "LATER", DAYS[5]),
                split("LATER", DAYS[9], 4),
            ],
        )
        for mode in ADJUSTMENTS:
            rows = []
            for i, day in enumerate(DAYS[:8]):
                raw = bar(day, "EARLY" if i < 2 else "MID" if i < 5 else "LATER", "2" if i < 3 else "6", i != 1)
                scale = 3 if i == 2 else 4 if i >= 5 else 1
                rows.append(scaled(raw, Decimal(scale)) if mode == "all" or "split" in mode else raw)
            inputs["views"][mode]["bars"] = rows
        result, info = split_continuity.assess(inputs, DAYS[5])
        self.assertEqual(info["sessions"], 5)
        self.assertEqual([r["close"] for r in result["all"].values()], ["24"] * 5)
        self.assertEqual(result["split"][DAYS[1]]["volume"], "0")
        self.assertEqual(result["all"][DAYS[1]]["trade_count"], "0")
        self.assertEqual(list(result["raw"].values()), inputs["views"]["raw"]["bars"][:5])
        self.assertEqual([r["volume"] for r in result["split"].values()], ["6", "0", "6", "20", "20"])

    def test_same_displayed_label_requires_an_arrival_and_an_independent_mapped_source(self):
        inputs = fixture()
        inputs.update(
            ranges=[span("EARLY", 0, 6), span("LATER", 7, -1)],
            actions=[rename("OUT", "EARLY", CUT), rename("EARLY", "LATER", DAYS[7]), split("LATER", DAYS[9], 4)],
        )
        for view in inputs["views"].values():
            for row in view["bars"]:
                row["tickers"] = ["EARLY"]
        self.assertEqual(split_continuity.assess(inputs, CUT)[0]["all"][DAYS[0]]["close"], "8")
        inputs["actions"].pop(0)
        with self.assertRaisesRegex(UnsupportedInterval, "dated arrival"):
            split_continuity.assess(inputs, CUT)

    def test_only_later_different_issue_cash_with_a_common_discount_can_be_removed(self):
        inputs = fixture()
        inputs["actions"].append(
            dict(
                id="cash",
                action_type="cash_dividend",
                symbol="EARLY",
                ex_date=DAYS[6],
                cusip="987654321",
                rate="0.02",
            )
        )
        for mode, view in inputs["views"].items():
            if mode == "all" or "dividend" in mode:
                for r in view["bars"][:2]:
                    r.update(dict.fromkeys(("open", "high", "low", "close", "vwap"), "1.98"))
        result, desc = split_continuity.assess(inputs, CUT)
        self.assertTrue(desc["displaced_cash"])
        self.assertEqual(result["all"][DAYS[0]]["close"], "8")
        self.assertEqual(result["dividend"][DAYS[0]]["close"], "2")
        for change in ({"ex_date": DAYS[1]}, {"cusip": "123456789"}, {"cusip": ""}):
            other = deepcopy(inputs)
            other["actions"][-1].update(change)
            with self.assertRaises(UnsupportedInterval):
                split_continuity.assess(other, CUT)
        for m, view in inputs["views"].items():
            if m == "all" or "dividend" in m:
                view["bars"][0]["vwap"] = "1.97"
        with self.assertRaisesRegex(UnsupportedInterval, "one later discount"):
            split_continuity.assess(inputs, CUT)

    def test_competing_terms_unrelated_labels_and_separate_adjustments_are_not_smoothed(self):
        for change in (
            lambda v: v["actions"].append(split("LATER", CUT, 2)),
            lambda v: v["actions"].append(split("LATER", DAYS[9], 4)),
            lambda v: v["actions"][0].update(new_cusip="987654321"),
            lambda v: v["actions"][1].update(old_rate=3),
            lambda v: v["actions"][1].update(ex_date=DAYS[4]),
            lambda v: v["actions"][0].update(process_date=DAYS[6]),
            lambda v: v["switches"][CUT].__setitem__(1, "OTHER"),
            lambda v: v["views"]["all"]["bars"][0].update(vwap="1.98"),
            lambda v: v["views"]["split"]["bars"][2].update(tickers=["CONTESTED"]),
            lambda v: v["views"]["split"]["bars"][3].update(volume="99"),
            lambda v: v["views"]["raw"]["bars"][2].update(close="6"),
        ):
            case = fixture()
            change(case)
            with self.subTest(change=change), self.assertRaises(UnsupportedInterval):
                split_continuity.assess(case, CUT)

    def test_checkpoint_survives_interrupted_commit_and_changed_selection_reassesses(self):
        with TemporaryDirectory() as folder:
            store = Path(folder)
            (store / "end_of_day/pricing").mkdir(parents=True)
            binding = dict(repair_kind="split_continuity", cut=CUT, public_id=PID, decision_generation="one")
            load = Mock(return_value=fixture())
            with patch("uuid.uuid4", side_effect=OSError("stop")), self.assertRaises(OSError):
                pricing.acquire_selected(store, binding, load, None)
            load.assert_called_once_with()
            never = Mock(side_effect=AssertionError("reopened"))
            with patch.object(split_continuity, "assess", side_effect=AssertionError("repeated decision")):
                result = pricing.acquire_selected(store, binding, never, None)
                self.assertEqual(result, pricing.acquire_selected(store, binding, never, None))
                with self.assertRaisesRegex(AssertionError, "reopened"):
                    pricing.acquire_selected(store, {**binding, "decision_generation": "other"}, never, None)


class RetainContinuityTests(TestCase):
    def setUp(self):
        inputs = fixture()
        _, result = split_continuity.assess(inputs, CUT)
        result.update(public_id=PID, source_decision="g", token="2" * 32)
        members = {"EARLY": "old", "LATER": "peer"}
        group = dict(decision_generation="g", references=dict(pricing=members, lineage=members))
        self.scope = lineage.bound_descriptor(group, result)
        request = dict(feed="sip", asof=DAYS[-1], end_exclusive=DAYS[-1])
        self.change = dict(source_sha256="old", changed_from=DAYS[5])
        self.source = dict(latest_request=request, history_changes=[self.change])
        run = dict(owner=PID, tickers=["EARLY"], state="selected", **{"from": DAYS[0], "to": DAYS[1]})
        choices = {"views": dict.fromkeys(ADJUSTMENTS, 0), "partitions": [{"runs": [run]}]}
        self.before = dict(
            source_sha256="old",
            anchor_month="2026-03",
            boundaries={"current_month": "old"},
            input_sources=members,
            pricing_request={**request, "history_start": None},
            evidence={"corporate_actions": inputs["actions"]},
            assignment_handoffs={"current_month": {"observation_choices": choices}},
        )
        self.before[lineage.FIELD] = {PID: self.scope}
        self.after = deepcopy(self.before)
        self.after.pop(lineage.FIELD)
        self.after.update(source_sha256="changed", boundaries={"current_month": "changed"})
        self.after["input_sources"]["EARLY"] = "changed"
        self.choices = self.after["assignment_handoffs"]["current_month"]["observation_choices"]

    def retain(self):
        with (
            patch.object(lineage.storage, "read_boundaries", side_effect=AssertionError("reopened assignments")),
            patch.object(pricing, "assemble", side_effect=AssertionError("opened payload")),
            patch.object(split_continuity, "assess", side_effect=AssertionError("recalculated price")),
        ):
            lineage.retain(self.before, self.after, full_materialization=True, source=self.source)
        return self.after.get(lineage.FIELD, {}).get(PID)

    def test_only_contributing_dates_and_views_keep_their_binding_across_rollover(self):
        self.after["anchor_month"] = "2026-04"
        self.after["boundaries"] = {"current_year": "rebuilt"}
        handoffs = self.after["assignment_handoffs"]
        handoffs["current_year"] = handoffs.pop("current_month")
        self.assertIs(self.retain(), self.scope)
        self.choices["views"]["all"] = 1
        self.choices["partitions"].append({"runs": []})
        self.assertIsNone(self.retain())

    def test_material_price_owner_mapping_membership_and_term_changes_invalidate(self):
        for change in (
            lambda: self.change.update(changed_from=DAYS[1]),
            lambda: self.source["latest_request"].update(feed="other"),
            lambda: self.after["assignment_handoffs"].clear(),
            lambda: self.choices["partitions"][0]["runs"][0].update(owner="other"),
            lambda: self.choices["partitions"][0]["runs"][0].update(tickers=["other"]),
            lambda: self.after["input_sources"].update(OTHER="other"),
            lambda: self.after["evidence"]["corporate_actions"][1].update(old_rate=5),
        ):
            self.setUp()
            change()
            with self.subTest(change=change):
                self.assertIsNone(self.retain())

    def test_changed_peer_excluded_from_all_modes_and_irrelevant_actions(self):
        self.change["changed_from"] = DAYS[0]
        for receipt in (self.before, self.after):
            part = receipt["assignment_handoffs"]["current_month"]["observation_choices"]["partitions"][0]
            part["runs"][0].update(state="superseded")
        self.after["evidence"]["corporate_actions"].append(split("EARLY", DAYS[10], 7))
        self.assertIs(self.retain(), self.scope)
        self.choices["partitions"][0]["runs"][0].update(state="selected")
        self.assertIsNone(self.retain())


class PublishedContinuityTests(TestCase):
    def test_command_to_online_export_and_repeat_without_provider_or_prior_input_reads(self):
        import test_alpaca_lineage_build as building
        from test_alpaca_pricing_download import FakeClient, direct_adjustment_observations

        from alpaca_end_of_day import DataLibrary
        from alpaca_end_of_day._standalone_group import ExportGroup
        from libs import alpaca_cli
        from libs.alpaca_pricing_download.download import download_pricing
        from libs.alpaca_serving_catalogue.producer import maintain

        case = building.LineageBuildTests()
        case.setUp()
        self.addCleanup(case.doCleanups)

        class Feed(FakeClient):
            def fetch(self, symbol, adjustment, start, end, *, asof=None):
                rows = super().fetch(symbol, adjustment, start, end, asof=asof)
                result = []
                for row in rows:
                    adjusted = adjustment == "all" or "split" in adjustment
                    current = row["t"][:10] >= DAYS[9] or (symbol == "LATER" and adjusted)
                    result.append(
                        {
                            **row,
                            "v": 20 if current else 80,
                            "n": 5,
                            **dict.fromkeys(("o", "h", "l", "c", "vw"), Decimal(8 if current else 2)),
                        }
                    )
                return result

        end = "2026-04-01"
        with direct_adjustment_observations():
            for name, first, last in (("EARLY", DAYS[0], CUT), ("LATER", CUT, end)):
                download_pricing(case.store, name, end, client=Feed(building.informative_bars(first, last)))
        actions = fixture()["actions"]
        actions[1].update(process_date=DAYS[9], old_cusip="123456789", new_cusip="123456790")
        identity = building.IdentityClient(
            {n: building.asset("LATER", "shared-id") for n in ("EARLY", "LATER", "123456789", "123456790")},
            actions,
        )
        case.run_build(symbols=["EARLY", "LATER"], client=identity)
        self.assertTrue(maintain(case.store, bootstrap=True)["complete"])
        (security,) = DataLibrary(store=case.store).list_securities()
        pid = security.public_id
        args = alpaca_cli.build_parser().parse_args(
            [
                "pricing",
                "repair-split-continuity",
                "--store",
                str(case.store),
                "--public-id",
                pid,
                "--session",
                CUT,
            ]
        )
        self.assertEqual(alpaca_cli._store_operation_mode(args), "exclusive")
        with (
            patch("libs.alpaca_pricing_download.http.BarsClient.fetch", side_effect=AssertionError("provider")),
            alpaca_cli._store_operation(args),
        ):
            result = alpaca_cli.dispatch(args)
            self.assertEqual(result["http_requests"], 0)
            self.assertEqual(result["outcomes"][0]["status"], "published")
            with (
                patch.object(
                    ExportGroup, "dated_acquisition_inputs", side_effect=AssertionError("repeated assembly")
                ),
                patch.object(pricing, "acquire_selected", side_effect=AssertionError("repeated acquisition")),
            ):
                self.assertEqual(alpaca_cli.dispatch(args)["outcomes"][0]["status"], "already_published")
        with DataLibrary(store=case.store).open_history_export(public_ids=[pid]) as stream:
            item = next(stream.iter_histories())
            self.assertEqual([b["close"] for b in item.views["all"]["bars"]], ["8"] * len(DAYS))
            self.assertEqual([b["close"] for b in item.views["raw"]["bars"]], ["2"] * 9 + ["8"] * 3)
            self.assertEqual(
                [b["tickers"] for b in item.views["raw"]["bars"]], [["EARLY"]] * 2 + [["LATER"]] * 10
            )

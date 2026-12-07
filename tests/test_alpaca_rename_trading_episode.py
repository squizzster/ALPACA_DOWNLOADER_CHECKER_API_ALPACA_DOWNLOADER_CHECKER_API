"""Production correlation bounds a former tape and observes the successor seam."""

from copy import deepcopy
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from test_alpaca_name_change_evidence import inputs_for, raw_segments

from libs.alpaca_end_of_day_security_correlation import rename_trading_episode
from libs.alpaca_end_of_day_security_correlation.row_correlation import CorrelationCache, _grid
from libs.alpaca_lineage_build.correlation_policy import load_authorized_policy
from libs.alpaca_lineage_build.transform import correlate
from libs.common.us_equity_market_session_calendar import expected_market_session_coverage


def fixture(prefix):
    old, new, unit, warrant = (f"{prefix}{suffix}" for suffix in ("OLD", "NEW", "U", "W"))
    days = expected_market_session_coverage("2024-01-02", "2024-08-08").session_dates
    trade_start = days.index("2024-07-11")
    seam_start = days.index("2024-08-02")

    def priced(start, stop, base, *, traded=True):
        return [
            dict(
                t=day + "T12:00:00Z",
                **dict.fromkeys(("o", "h", "l", "c"), str(base + index if traded else base)),
                v="1000" if traded else "0",
                n="10" if traded else "0",
                vw=str(base + index) if traded else "0",
            )
            for index, day in enumerate(days[start:stop])
        ]

    earlier = priced(0, 5, 50)
    carry = priced(5, trade_start, 54, traded=False)
    episode = priced(trade_start, seam_start, 10)
    successor = priced(seam_start, len(days), 20)
    rename = dict(
        id="rename",
        action_type="name_change",
        old_symbol=old,
        new_symbol=new,
        old_cusip="123456782",
        new_cusip="123456782",
        process_date=days[-1],
    )
    split = dict(
        id="separate",
        action_type="unit_split",
        old_symbol=unit,
        new_symbol=old,
        alternate_symbol=warrant,
        old_cusip="345678904",
        new_cusip="234567891",
        alternate_cusip="456789018",
        old_rate=1,
        new_rate=1,
        alternate_rate=0.5,
        effective_date=days[seam_start],
        process_date=days[seam_start],
    )
    endpoints = (
        (old, rename["old_cusip"], "arriving", rename, "old"),
        (new, rename["new_cusip"], "arriving", rename, "new"),
        (old, split["new_cusip"], "common", split, "new"),
        (unit, split["old_cusip"], "unit", split, "old"),
    )
    facts = {
        "corporate_actions": [rename, split],
        "asset_lookups": [
            dict(
                lookup_kind="cusip",
                lookup=cusip,
                found=True,
                outcome="found",
                http_status=200,
                asset={"id": owner, "symbol": label, "class": "us_equity"},
            )
            for label, cusip, owner, _, _ in endpoints[1:]
        ],
        "symbol_occupancy_evidence": [
            dict(
                symbol=label,
                cusip=cusip,
                asset_id=owner,
                evidence=[
                    dict(
                        action_id=action["id"],
                        action_type=action["action_type"],
                        role=role,
                        process_date=action["process_date"],
                    )
                ],
            )
            for label, cusip, owner, action, role in endpoints
        ],
        "query": dict(
            corporate_actions_data_quality="complete",
            corporate_actions_start="2024-01-01",
            corporate_actions_end="2024-12-31",
        ),
        "queried_symbols": [old, new],
    }
    histories = {old: earlier + carry + episode, new: carry + episode + successor}
    return old, new, facts, histories, (days[trade_start], days[seam_start], days[-1])


class RenameTradingEpisodeTests(TestCase):
    def prepared_case(self, old, new, facts, histories):
        items = inputs_for(histories, asofs={old: "2024-08-08", new: "2024-08-08"})
        for item in items.values():
            item.source["latest_request"]["end_exclusive"] = "2024-08-08"
            for download in item.downloads.values():
                download.manifest["request_to"] = "2024-08-08"
        peers = {symbol: {**facts, "query": {**facts["query"], "input_symbol": symbol}} for symbol in items}
        return items, peers

    def run_case(self, old, new, facts, histories):
        items, peers = self.prepared_case(old, new, facts, histories)
        return correlate(Path("."), items, peers, policy=load_authorized_policy())

    def test_automatic_rule_leaves_the_old_episode_ownerless_and_bounds_both_labels(self):
        for prefix in ("QA", "RX"):
            old, new, facts, rows, (first, seam, process) = fixture(prefix)
            with (
                self.subTest(prefix=prefix),
                patch.object(rename_trading_episode, "assess", wraps=rename_trading_episode.assess) as producer,
            ):
                reports = self.run_case(old, new, facts, rows)
                producer.assert_called_once()
            (former,) = raw_segments(reports[old])
            self.assertEqual(former["first_session_date"], first)
            self.assertEqual(former["historical_symbol"], old)
            self.assertEqual(former["correlation_method"], rename_trading_episode.NAME)
            self.assertIsNone(former["canonical_security"]["alpaca_asset_id"])
            self.assertIsNone(former["canonical_security"]["cusip"])
            unresolved = raw_segments(reports[old], "uncorrelated")
            self.assertEqual(
                [piece["reason_codes"][0] for piece in unresolved],
                [
                    "earlier_traded_episode_owner_not_established",
                    "rename_pre_entry_carry_non_observation",
                ],
            )
            successor, recorded = raw_segments(reports[new])
            self.assertEqual(successor["first_session_date"], seam)
            self.assertEqual(recorded["first_session_date"], process)
            self.assertEqual(
                successor["canonical_security"]["security_id"], former["canonical_security"]["security_id"]
            )

    def test_missing_component_incomplete_grid_and_competing_owner_do_not_create_a_new_owner(self):
        for condition in ("missing_component", "missing_session", "rival"):
            old, new, facts, rows, (_, seam, _) = fixture("TZ")
            if condition == "missing_component":
                facts["corporate_actions"].pop()
            elif condition == "missing_session":
                rows[new] = [row for row in rows[new] if not row["t"].startswith(seam)]
            else:
                facts["symbol_occupancy_evidence"] = deepcopy(facts["symbol_occupancy_evidence"])
                facts["symbol_occupancy_evidence"].append(
                    dict(
                        symbol=new,
                        cusip="555555555",
                        asset_id="rival",
                        evidence=[
                            dict(action_id="rival", process_date=seam, action_type="name_change", role="new")
                        ],
                    )
                )
            with self.subTest(condition=condition):
                reports = self.run_case(old, new, facts, rows)
                self.assertFalse(
                    any(
                        segment["correlation_method"] == rename_trading_episode.NAME
                        for symbol in (old, new)
                        for segment in raw_segments(reports[symbol])
                    )
                )

    def test_retry_reuses_the_completed_group_proof_and_changed_generation_reselects_it(self):
        old, new, facts, rows, _ = fixture("CK")
        inputs, evidence = self.prepared_case(old, new, facts, rows)
        policy = load_authorized_policy()
        original = CorrelationCache.rename_trading_episode

        def interrupt_after_assessment(cache, symbol):
            result = original(cache, symbol)
            if result is not None:
                raise RuntimeError("interrupted after assessing the episode")
            return result

        with (
            patch.object(rename_trading_episode, "assess", wraps=rename_trading_episode.assess) as producer,
            patch("libs.alpaca_end_of_day_security_correlation.row_correlation._grid", wraps=_grid) as grids,
        ):
            with (
                patch.object(CorrelationCache, "rename_trading_episode", interrupt_after_assessment),
                self.assertRaisesRegex(RuntimeError, "interrupted after assessing"),
            ):
                correlate(Path("."), inputs, evidence, policy=policy)
            reports = correlate(Path("."), inputs, evidence, policy=policy)
            producer.assert_called_once()
            self.assertEqual(grids.call_count, 2)
            self.assertEqual(raw_segments(reports[old])[0]["correlation_method"], rename_trading_episode.NAME)
            inputs[new].source_sha256 = "b" * 64
            correlate(Path("."), inputs, evidence, policy=policy)
            self.assertEqual(producer.call_count, 2)
            self.assertEqual(grids.call_count, 4)

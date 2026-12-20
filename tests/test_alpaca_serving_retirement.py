"""The last serving consumer retires a whole component, including its prior contributions."""

import fcntl
import json
import sqlite3
from contextlib import ExitStack, closing
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

import test_alpaca_serving_incremental as incremental
from test_alpaca_end_of_day_api import NativeCase, valid_bars
from test_alpaca_lineage_build import IdentityClient, asset

from alpaca_end_of_day import StandaloneReader, standalone
from alpaca_end_of_day._standalone_group import GroupSnapshot
from libs.alpaca_lineage_build import recovery_handoffs as recovery
from libs.alpaca_lineage_build import storage as lineage
from libs.alpaca_lineage_build.pipeline import run_lineage
from libs.alpaca_pipeline.state import restore_recovery
from libs.alpaca_pricing_download.contract import ADJUSTMENTS
from libs.alpaca_serving_catalogue import policy, producer, storage, work
from libs.alpaca_serving_catalogue.contract import CatalogueError


class ServingRetirementTests(NativeCase):
    def append(self, end="2026-10-15"):
        incremental.IncrementalServingTests.append(self, "TEST", end, valid_bars("2026-10-14", end))

    def forbid_replay(self, *, validated=False):
        blocked = ExitStack()
        for owner, method in (
            (producer, "evaluate"),
            (policy, "_bar_reasons"),
            (StandaloneReader, "_open_group"),
            (GroupSnapshot, "serving_histories"),
            (GroupSnapshot, "metadata_evidence"),
            (lineage, "selected_document"),
            (standalone, "read_artifact"),
            (standalone, "load_source"),
        ):
            blocked.enter_context(patch.object(owner, method, side_effect=AssertionError(method)))
        if validated:
            for method in ("validate_group", "_late_bar_projection"):
                blocked.enter_context(patch.object(storage, method, side_effect=AssertionError(method)))
        return blocked

    def test_shared_serving_rows_keep_logical_checks_and_public_mutability(self):
        histories = GroupSnapshot.serving_histories

        def observe(*args, **kwargs):
            views, coverage = histories(*args, **kwargs)
            self.assertEqual(set(views), set(ADJUSTMENTS))
            self.assertEqual(len({id(v["bars"]) for v in views.values()}), 1)
            self.assertEqual(set(coverage), set(ADJUSTMENTS))
            return views, coverage

        with (
            patch.object(work, "read_handoffs", side_effect=AssertionError("no prior group")),
            patch.object(GroupSnapshot, "serving_histories", new=observe),
            patch.object(policy, "Decimal", wraps=Decimal) as numbers,
            patch.object(policy, "timestamp", wraps=policy.timestamp) as instants,
        ):
            result = producer.maintain(self.store, bootstrap=True)
        self.assertTrue(result["complete"], result)
        self.assertEqual(result["checked_bars"], 8 * len(self.bars))
        self.assertEqual(numbers.call_count, 7 * len(self.bars))
        self.assertEqual(instants.call_count, len(self.bars))
        public = StandaloneReader(self.store).get_histories("TEST")["views"]
        public["raw"]["bars"][0]["tickers"].clear()
        public["raw"]["bars"][0]["open"] = "changed"
        public["raw"]["bars"].pop()
        self.assertEqual(len(public["all"]["bars"]), len(self.bars))
        self.assertEqual(public["all"]["bars"][0]["tickers"], ["TEST"])
        self.assertNotEqual(public["all"]["bars"][0]["open"], "changed")

        self.append()
        with (
            patch.object(work, "read_handoffs", side_effect=AssertionError("pricing changed")),
            patch.object(producer, "policy", wraps=producer.policy) as applicable,
        ):
            self.assertTrue(producer.maintain(self.store)["complete"])
        applicable.assert_called_once_with()

    def test_aliases_keep_dated_labels_coverage_and_volume_rules_separate(self):
        rows = (("2026-10-14T04:00:00Z", "12", "13", "10", "11", "0", "7", "11"),)
        segment = {
            "security_identity": {"security_id": "example"},
            "historical_symbol": "TEST",
            "row_start": 1,
            "row_end": 1,
            "observation_selection": "selected",
        }
        kind = "current_month"
        source = {"symbol": "TEST", "boundaries": {kind: {"sha256": "one"}}}
        fixture = SimpleNamespace(
            _assignments={
                "TEST": [
                    (a, kind, {**segment, "historical_symbol": "ALT"} if a == "all" else segment)
                    for a in ADJUSTMENTS
                ]
            },
            _sources={"TEST": source},
            _reader=SimpleNamespace(store=self.store),
            _cache=SimpleNamespace(maximum_bytes=0),
            _dated_intervals={},
        )
        prefix = {
            "rows": {},
            "offsets": {"TEST": {a: {kind: 0} for a in ADJUSTMENTS}},
            "last_session": "2026-10-13",
            "coverage": {a: {"version": 2, "sources": [a]} for a in ADJUSTMENTS},
        }
        with (
            recovery.operation(self.store),
            patch.object(standalone, "read_artifact", side_effect=AssertionError("reopened held rows")),
        ):
            recovery.remember_partition(self.store, "TEST", kind, "one", dict.fromkeys(ADJUSTMENTS, rows))
            with patch.object(recovery, "recall", wraps=recovery.recall) as held:
                views, coverage = GroupSnapshot.serving_histories(fixture, "example", prefix=prefix)
            held.assert_called_once_with(self.store, "pricing_partition", ("TEST", kind, "one"))
            for name in ADJUSTMENTS:
                self.assertCountEqual(coverage[name]["sources"], [name, "TEST"])
            self.assertIs(views["raw"]["bars"], views["split"]["bars"])
            self.assertEqual(views["raw"]["bars"][0]["tickers"], ["TEST"])
            self.assertEqual(views["all"]["bars"][0]["tickers"], ["ALT"])
            self.assertEqual(len(policy._physical_views(views)), 2)
            row = views["raw"]["bars"][0]
            split = {"split", "split,dividend", "split,spin-off", "all"}
            for name in ADJUSTMENTS:
                self.assertEqual(policy._bar_reasons(row, name), set() if name in split else {"volume_domain"})
            self.assertFalse(policy._bar_reasons(row, split))
            self.assertEqual(policy._bar_reasons(row, ADJUSTMENTS), {"volume_domain"})
            source["boundaries"][kind]["sha256"] = "two"
            different = ((rows[0][0], "10", *rows[0][2:]),)
            recovery.remember_partition(
                self.store, "TEST", kind, "two", {**dict.fromkeys(ADJUSTMENTS, rows), "raw": different}
            )
            with patch.object(recovery, "recall", wraps=recovery.recall) as held:
                revised, _ = GroupSnapshot.serving_histories(fixture, "example", prefix=prefix)
            held.assert_called_once_with(self.store, "pricing_partition", ("TEST", kind, "two"))
            self.assertEqual(len(policy._physical_views(revised)), 3)
            self.assertEqual(revised["raw"]["bars"][0]["open"], "10")

    def test_invalid_group_or_separate_metadata_fails_before_sqlite(self):
        self.bootstrap()
        group = self.catalogue_groups("TEST")["TEST"]
        for extra in ({"metadata_evidence": {"unusable": float("nan")}}, {"invalid": float("inf")}):
            with (
                self.subTest(extra=extra),
                patch.object(storage, "connect_sqlite", side_effect=AssertionError("opened writer")),
                self.assertRaisesRegex(CatalogueError, "invalid new serving decision"),
            ):
                storage.commit(self.store, {"TEST"}, [{**group, **extra}])

    def test_rollback_then_peer_commit_reuses_decision_projection_and_prior_body(self):
        self.add_symbol("ZED")
        self.bootstrap()
        self.append()
        self.publish_change(lambda receipt, _: receipt["evidence"].update(warnings=["changed"]), "ZED")
        write = storage._write_state
        failed = []

        def interrupt(*args, **kwargs):
            if not failed:
                failed.append(True)
                raise OSError("before catalogue commit")
            return write(*args, **kwargs)

        with recovery.operation(self.store, serving=True):
            with patch.object(storage, "_write_state", new=interrupt):
                result = producer.maintain(self.store)
            self.assertEqual(result["pending_symbols"], ["TEST"], result)
            self.assertEqual(result["published_components"], 1)
            self.assertEqual(result["checked_bars"], 8)
            attempts = recovery.serving_attempts(self.store)
            self.assertEqual(set(attempts), {"TEST"})
            pending = attempts["TEST"]
            self.assertIsNotNone(pending.selection)
            self.assertFalse(pending.histories)
            self.assertIsNone(pending.prepared)
            self.assertEqual(set(recovery._selected.get().values.by_symbol), {"TEST"})
            connect = storage.connect_sqlite
            commit = storage.commit

            def guard(*args, **kwargs):
                connection = connect(*args, **kwargs)

                # Reject SELECT body FROM groups, allowing compact selector reads.
                def authorize(action, table, column, database, trigger):
                    if action == sqlite3.SQLITE_READ and (table, column) == ("groups", "body"):
                        return sqlite3.SQLITE_DENY
                    return sqlite3.SQLITE_OK

                connection.set_authorizer(authorize)
                return connection

            def locked(store, previous, groups, **kwargs):
                self.assertIs(groups[0], pending.decision)
                with (store / "end_of_day/pricing/TEST/.download.lock").open("rb") as stream:
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                return commit(store, previous, groups, **kwargs)

            encode = storage.encoded

            def selector_only(value):
                self.assertEqual(value.get("boundary"), "alpaca_standalone_serving_catalogue")
                return encode(value)

            with (
                self.forbid_replay(validated=True),
                patch.object(storage, "connect_sqlite", new=guard),
                patch.object(storage, "commit", new=locked),
                patch.object(storage, "encoded", new=selector_only),
            ):
                retry = producer.maintain(self.store)
            self.assertTrue(retry["complete"], retry)
            self.assertEqual((retry["reused_groups"], retry["checked_bars"]), (1, 0))
            self.assertFalse(attempts)
            self.assertFalse(recovery._selected.get().values)
        with closing(storage.connect_sqlite(storage.path(self.store), readonly=True)) as db:
            self.assertEqual(
                db.execute("SELECT selection,body FROM groups WHERE group_key='TEST'").fetchone(),
                (pending.selection, pending.validated.body),
            )
            self.assertEqual(
                db.execute("SELECT * FROM metadata_evidence WHERE group_key='TEST'").fetchone(),
                pending.validated.metadata,
            )
            self.assertEqual(json.loads(pending.validated.metadata[-1]), pending.decision["metadata_evidence"])
            self.assertNotIn("metadata_evidence", json.loads(pending.validated.body))
            self.assertEqual(
                tuple(db.execute("SELECT * FROM securities WHERE group_key='TEST'")),
                pending.validated.securities,
            )
        self.assertEqual(
            self.catalogue_groups("TEST")["TEST"]["decision_generation"], pending.decision["decision_generation"]
        )

    def test_interruption_between_assessment_and_metadata_keeps_the_assessment(self):
        self.bootstrap()
        self.append()
        with recovery.operation(self.store, serving=True):
            with patch.object(GroupSnapshot, "metadata_evidence", side_effect=OSError("before projection")):
                self.assertEqual(producer.maintain(self.store)["failed"], 1)
            decision = recovery.serving_attempts(self.store)["TEST"].decision
            self.assertNotIn("metadata_evidence", decision)
            with self.forbid_replay():
                result = producer.maintain(self.store)
            self.assertTrue(result["complete"], result)
            self.assertEqual(result["checked_bars"], 0)
            self.assertEqual(set(decision["metadata_evidence"]), {decision["securities"][0]["public_id"]})
            self.assertFalse(recovery.serving_attempts(self.store))

    def test_changed_source_blocks_held_decision_and_new_lineage_selects_fresh_work(self):
        self.bootstrap()
        self.append()
        with recovery.operation(self.store, serving=True):
            with patch.object(storage, "commit", side_effect=OSError("before transaction")):
                self.assertEqual(producer.maintain(self.store)["failed"], 1)
            old = recovery.serving_attempts(self.store)["TEST"].decision
            incremental.IncrementalServingTests.append(
                self, "TEST", "2026-10-16", valid_bars("2026-10-15", "2026-10-16"), lineage=False
            )
            with (
                self.forbid_replay(),
                patch.object(storage, "commit", side_effect=AssertionError("stale commit")),
            ):
                failed = producer.maintain(self.store)
            self.assertEqual(failed["pending_symbols"], ["TEST"])
            self.assertIn("pricing selection changed", failed["failures"][0]["error"])
            result = run_lineage(self.store, ["TEST"], identity_client=IdentityClient({"TEST": asset("TEST")}))
            self.assertEqual(result["failed"], 0, result)
            current = producer.maintain(self.store)
            self.assertTrue(current["complete"], current)
            self.assertEqual(current["evaluated_groups"], 1)
            self.assertEqual(current["checked_bars"], 16)
            self.assertFalse(recovery.serving_attempts(self.store))
        self.assertNotEqual(
            self.catalogue_groups("TEST")["TEST"]["decision_generation"], old["decision_generation"]
        )

    def test_prior_component_split_survives_failure_then_retires_both_members_after_ack(self):
        self.add_symbol("OTHER")
        incremental.IncrementalServingTests.connect_group(self, "TEST", "OTHER")
        self.bootstrap()

        def disconnect(receipt, _):
            name = receipt["symbol"]
            receipt.update(input_sources={name: receipt["source_sha256"]}, dependencies=[])

        for symbol in ("TEST", "OTHER"):
            self.publish_change(disconnect, symbol)
        with recovery.operation(self.store, serving=True):
            incoming = {
                ("pricing_partition", (symbol, "current_year", "previous")): object()
                for symbol in ("TEST", "OTHER", "UNRELATED")
            }
            restore_recovery(self.store, {"store": str(self.store), "values": incoming}, lambda v: v)
            active = recovery._selected.get().values
            with patch.object(storage, "commit", side_effect=OSError("before transaction")):
                interrupted = producer.maintain(self.store, symbols=["TEST"])
            self.assertEqual(interrupted["pending_symbols"], ["OTHER", "TEST"], interrupted)
            self.assertEqual(set(recovery.serving_attempts(self.store)), {"TEST", "OTHER"})
            selectors = recovery.pricing_selectors

            def before_commit(store, names):
                self.assertTrue(recovery.serving_attempts(store), "selector probe after commit")
                return selectors(store, names)

            with (
                self.forbid_replay(),
                patch.object(work, "acknowledge", side_effect=OSError("after commit")),
                patch.object(recovery, "pricing_selectors", new=before_commit),
            ):
                committed = producer.maintain(self.store, symbols=["TEST"])
            self.assertEqual(committed["published_components"], 1)
            self.assertFalse(recovery.serving_attempts(self.store))
            self.assertEqual(len(incoming), 3)
            with (
                self.forbid_replay(validated=True),
                patch.object(work, "read_handoffs", side_effect=AssertionError("already committed")),
                patch.object(storage, "commit", side_effect=AssertionError("second commit")),
                patch.object(type(active), "items", side_effect=AssertionError("operation inventory scan")),
            ):
                retry = producer.maintain(self.store)
            self.assertTrue(retry["complete"], retry)
            self.assertEqual(retry["reused_groups"], 2)
            self.assertEqual(set(active.by_symbol), {"UNRELATED"})
            self.assertEqual(active, incoming)
            self.assertEqual(len(incoming), 1)
            self.assertFalse(recovery.serving_attempts(self.store))

    def test_early_failure_keeps_assembled_histories_and_nonterminal_source_inputs(self):
        self.bootstrap()
        self.append()
        with recovery.operation(self.store):
            with patch.object(policy, "_bar_reasons", side_effect=OSError("before checks")):
                self.assertEqual(producer.maintain(self.store)["failed"], 1)
            held = recovery.serving_attempts(self.store)["TEST"]
            self.assertTrue(held.histories)
            self.assertIsNone(held.decision)
            with (
                patch.object(GroupSnapshot, "serving_histories", side_effect=AssertionError("reassembled")),
                patch.object(policy, "select_prefixes", side_effect=AssertionError("reselected")),
            ):
                result = producer.maintain(self.store)
            self.assertTrue(result["complete"], result)
            self.assertEqual(result["checked_bars"], 8)
            self.assertFalse(held.histories)
            self.assertFalse(recovery.serving_attempts(self.store))
            self.assertTrue(any(kind == "receipt" for kind, _ in recovery._selected.get().values))

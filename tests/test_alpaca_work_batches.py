"""Accepted workflow outcomes commit once per batch without changing publications."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from libs.alpaca_lineage_build import universe_state as state
from libs.alpaca_lineage_build.contract import LineageError
from libs.alpaca_lineage_build.work_contract import WorkPolicy


class WorkBatchTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.store = Path(directory.name)
        state.initialize(self.store)
        self.work = {
            f"S{number}": {"obligation_id": f"obligation-{number}", "status": "pending", "attempts": 0}
            for number in range(20)
        }
        state.put_work_group(self.store, self.work)

    def finish(self, batch, symbol):
        return state.record_outcome(
            self.store,
            symbol,
            status="complete",
            outcome={"source_generation": symbol},
            attempts=1,
            expected=self.work[symbol],
            batch=batch,
        )

    def test_twenty_outcomes_share_one_connection_and_commit(self):
        before = state.read_state(self.store)["revision"]
        with patch.object(state, "connect_sqlite", wraps=state.connect_sqlite) as connect:
            with state.outcome_batch(self.store) as batch:
                statements = []
                batch.connection.set_trace_callback(statements.append)
                for symbol in self.work:
                    self.finish(batch, symbol)
        connect.assert_called_once()
        self.assertEqual(statements.count("COMMIT"), 1)
        self.assertEqual(state.read_state(self.store)["revision"], before + 1)
        self.assertTrue(
            all(item["status"] == "complete" for item in state.read_state(self.store)["work"].values())
        )

    def test_interruption_before_commit_rolls_back_every_outcome(self):
        before = state.read_state(self.store)
        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            with state.outcome_batch(self.store) as batch:
                self.finish(batch, "S0")
                self.finish(batch, "S1")
                raise RuntimeError("interrupted")
        self.assertEqual(state.read_state(self.store), before)

    def test_newer_obligation_prevents_stale_batch_acknowledgement(self):
        state.put_work(self.store, "S1", {**self.work["S1"], "obligation_id": "new-requirement"})
        before = state.read_state(self.store)
        with self.assertRaisesRegex(LineageError, "work changed"):
            with state.outcome_batch(self.store) as batch:
                self.finish(batch, "S0")
                self.finish(batch, "S1")
        self.assertEqual(state.read_state(self.store), before)

    def test_numerical_acknowledgement_rejects_a_superseded_operation_atomically(self):
        expected = {
            symbol: {
                **self.work[symbol],
                "reasons": ["advance_summary_coverage", "numerical_selection_incomplete"],
                "required_numerical_completion": {"version": 1, "operation_id": "prior"},
            }
            for symbol in ("S0", "S1")
        }
        state.put_work_group(self.store, expected)
        state.put_work(
            self.store, "S1", {"required_numerical_completion": {"version": 1, "operation_id": "new"}}
        )
        before = state.read_state(self.store, symbols=expected)
        with self.assertRaisesRegex(LineageError, "S1: numerical completion belongs to superseded work"):
            state.acknowledge_numerical_completions(self.store, expected)
        self.assertEqual(before, state.read_state(self.store, symbols=expected))

        state.acknowledge_numerical_completions(self.store, {"S0": expected["S0"]})
        after = state.read_state(self.store, symbols=expected)
        self.assertEqual(before["revision"] + 1, after["revision"])
        self.assertEqual(before["work"]["S1"], after["work"]["S1"])
        self.assertEqual({**self.work["S0"], "reasons": ["advance_summary_coverage"]}, after["work"]["S0"])

    def test_expired_batch_cannot_record_an_outcome(self):
        with state.outcome_batch(self.store) as batch:
            self.finish(batch, "S0")
        with self.assertRaisesRegex(LineageError, "no longer active"):
            self.finish(batch, "S1")

    def test_dependency_group_is_persisted_in_one_transaction_before_work(self):
        policy = WorkPolicy(self.store, {"symbols": {}}, {}, [], "2026-10-20")
        with patch.object(state, "connect_sqlite", wraps=state.connect_sqlite) as connect:
            policy.require_dependencies({"AAA", "BBB"}, "2026-10-20", {"BBB"})
        connect.assert_called_once()
        saved = state.read_state(self.store)["work"]
        self.assertNotIn("AAA", saved)
        self.assertEqual(saved["BBB"]["required_group"], ["AAA", "BBB"])
        self.assertTrue(saved["BBB"]["acquire"])

    def test_batch_rejects_another_store_thread_or_process(self):
        from concurrent.futures import ThreadPoolExecutor

        with state.outcome_batch(self.store) as batch:
            with self.assertRaisesRegex(LineageError, "another store"):
                state.record_outcome(self.store / "other", "S0", status="complete", outcome={}, batch=batch)
            with ThreadPoolExecutor(max_workers=1) as worker:
                with self.assertRaisesRegex(LineageError, "another store/owner"):
                    worker.submit(self.finish, batch, "S0").result()
            with patch.object(state.os, "getpid", return_value=-1):
                with self.assertRaisesRegex(LineageError, "another store/owner"):
                    self.finish(batch, "S0")
        self.assertEqual(state.read_state(self.store)["work"]["S0"]["status"], "pending")

    def test_group_failure_batches_requirements_and_outcomes_without_changing_retry_policy(self):
        policy = WorkPolicy(self.store, {"symbols": {}}, self.work, [], "2026-10-20")
        with patch.object(state, "connect_sqlite", wraps=state.connect_sqlite) as connect:
            policy.fail(set(self.work), {"reason": "incomplete"}, stage="completion")
        self.assertEqual(connect.call_count, 2)
        saved = state.read_state(self.store)["work"]
        for symbol, item in saved.items():
            self.assertEqual(item["status"], "retry")
            self.assertEqual(item["attempts"], 1)
            self.assertEqual(item["obligation_id"], self.work[symbol]["obligation_id"])
            self.assertIsNotNone(item["retry_after_utc"])

    def test_unfinished_outcomes_retain_each_selected_scope_without_rechecking_completion(self):
        work = {
            symbol: {
                **self.work[symbol],
                "pricing_end_exclusive": "2026-10-21",
                "required_group": ["S0", "S1"],
                "required_history_check": True,
                "correction_id": "accepted-correction",
            }
            for symbol in ("S0", "S1")
        }
        deferred = [{"symbol": "PUBLISHED_PEER"}, {"symbol": "UNRELATED"}]
        policy = WorkPolicy(self.store, {"symbols": {}}, work, deferred, "2026-10-21")
        entries = {
            "S0": {
                "source_sha256": "source",
                "group_members": ["PUBLISHED_PEER", "S0"],
                "projection": {
                    "processed_through": "2026-10-20T00:00:00Z",
                    "history_correction_id": "accepted-correction",
                    "update_obligation_id": "prior",
                    "pricing_request": {"history_start": "2016-01-01T00:00:00Z"},
                },
            }
        }
        policy.history_approved["S0"] = "source"
        with (
            patch.object(policy, "satisfying_entry", side_effect=AssertionError("repeated completion check")),
            patch.object(state, "read_state", side_effect=AssertionError("reopened work")),
            patch.object(state, "connect_sqlite", wraps=state.connect_sqlite) as connect,
        ):
            policy.fail_unfinished(["S0", "S1"], entries, {"S1": "pending", "OUTSIDE": "unrelated"})
        self.assertEqual(connect.call_count, 2)
        saved = state.read_state(self.store, symbols=list(work))["work"]
        reports = {item["symbol"]: item["completion"] for item in policy.failures}
        for symbol, facts in reports.items():
            self.assertEqual(facts, saved[symbol]["outcome"]["completion"])
            self.assertEqual(facts["obligation_id"], work[symbol]["obligation_id"])
            self.assertEqual(facts["required_end_exclusive"], "2026-10-21")
            self.assertEqual(facts["required_correction_id"], "accepted-correction")
            self.assertTrue(facts["required_history_check"])
            self.assertEqual(facts["pending_lineage_symbols"], ["S1"])
        self.assertEqual(reports["S0"]["published_through_exclusive"], "2026-10-20T00:00:00Z")
        self.assertEqual(reports["S0"]["published_correction_id"], "accepted-correction")
        self.assertEqual(reports["S0"]["approved_history_generation"], "source")
        self.assertEqual(reports["S0"]["blocked_group_symbols"], ["PUBLISHED_PEER"])
        self.assertNotIn("blocked_group_symbols", reports["S1"])
        self.assertIsNone(reports["S1"]["published_through_exclusive"])
        self.assertIsNone(reports["S1"]["approved_history_generation"])

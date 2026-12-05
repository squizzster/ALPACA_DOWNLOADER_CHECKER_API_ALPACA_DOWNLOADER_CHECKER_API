"""A newly discovered peer can extend a completed mapping replacement in the same update."""

import unittest
from contextlib import closing
from copy import deepcopy
from unittest.mock import patch

from test_alpaca_durable_maintenance import ActionCatalogueClient, ProcessInterrupted, fixture, rename
from test_alpaca_lineage_build import asset
from test_alpaca_pricing_download import bar

from libs.alpaca_lineage_build import mapping_advances, storage, universe_state
from libs.alpaca_lineage_build.contract import LineageError
from libs.alpaca_lineage_build.work_contract import WorkPolicy
from libs.alpaca_pricing_download import acquire, append, full_publication
from libs.alpaca_pricing_download.download import read_pricing_views
from libs.alpaca_pricing_download.storage import load_source
from libs.common.sqlite_connections import connect_sqlite


class SuccessorActions(ActionCatalogueClient):
    def execute_plan(self, plan):
        response = super().execute_plan(plan)
        for values, step in zip(response, plan["steps"], strict=True):
            for i, action in enumerate(step["actions"]):
                if action["strategy"] == "corporate_actions_batch" and "BBB" not in action["request"]["params"][
                    "symbols"
                ].split(","):
                    values[i] = []
        return response


class MappingCoverageAdvanceTests(unittest.TestCase):
    def expansion(self, case, client=SuccessorActions):
        old = {**asset("AAA", "changed-issuer"), "status": "inactive"}
        new = asset("BBB")
        case.identity = client([old, new], [rename()], exact={"AAA": old, "BBB": new, "111111111": new})
        case.live["BBB"] = [bar("2026-10-19")]

    def test_replacement_then_new_peer_advances_only_the_required_suffix(self):
        for positive in (False, True):
            with self.subTest(positive=positive), fixture() as case:
                self.expansion(case)
                if positive:
                    case.live["AAA"] = [*case.old, bar("2026-10-19", "55")]
                published = []
                accept = full_publication.accept_full_publication

                def record(context, source, generation, endpoints):
                    proof = accept(context, source, generation, endpoints)
                    if source["symbol"] == "AAA":
                        published.append(proof)
                    return proof

                def page(params):
                    if published and "AAA" in params["symbols"].split(","):
                        self.assertGreaterEqual(
                            params["start"][:10], "2026-10-17", "rechecked the completed replacement"
                        )
                    return case.page(params)

                with (
                    patch.object(full_publication, "accept_full_publication", side_effect=record),
                    patch.object(case.pricing, "_get", side_effect=page),
                ):
                    result = case.update("2026-10-20")
                self.assertTrue(result["complete"], result.get("failures"))
                self.assertEqual(len(published), 1)
                self.assertEqual(published[0].end_exclusive[:10], "2026-10-17")
                work = universe_state.read_state(case.store)["work"]["AAA"]
                self.assertEqual((work["status"], work["pricing_end_exclusive"]), ("complete", "2026-10-20"))
                indexed = storage.read_index(case.store / "end_of_day/lineage")["symbols"]["AAA"]
                self.assertEqual(indexed["projection"]["processed_through"][:10], "2026-10-20")
                self.assertEqual(len(read_pricing_views(case.store, "AAA")["all"]), len(case.old) + positive)

    def test_a_conditional_empty_peer_keeps_its_accepted_cutoff(self):
        with fixture() as case:
            self.expansion(case, ActionCatalogueClient)
            result = case.update("2026-10-20")
            self.assertTrue(result["complete"], result.get("failures"))
            covered = {
                symbol: load_source(case.store / "end_of_day/pricing" / symbol, symbol)["latest_request"][
                    "end_exclusive"
                ][:10]
                for symbol in ("AAA", "BBB")
            }
            self.assertEqual(covered, {"AAA": "2026-10-17", "BBB": "2026-10-20"})

    def test_an_unrelated_completed_correction_cannot_authorize_an_invalidated_source(self):
        with fixture() as case:
            self.expansion(case, ActionCatalogueClient)
            self.assertTrue(case.update("2026-10-20")["complete"])
            source = load_source(case.store / "end_of_day/pricing/AAA", "AAA")
            prior = source["acquisition_evidence_sha256"]
            self.assertTrue(prior)
            case.pages.clear()

            def unrelated(*args):
                self.fail("selected a correction under a mapping invalidation")

            result = acquire.acquire_selected(
                case.store,
                ["AAA"],
                "2026-10-20",
                client=case.pricing,
                invalidate={"AAA"},
                evidence_fingerprints={"AAA": prior},
                continued_correction_advance=unrelated,
            )
            self.assertEqual(result["failed"], 0, result)
            self.assertTrue(any(page["start"][:10] == "2016-01-04" for page in case.pages))

    def test_optional_handoff_rejects_malformed_selectors_at_ingress(self):
        with fixture() as case:
            self.expansion(case)
            with (
                patch.object(append, "publish_observed_empty_append", side_effect=ProcessInterrupted),
                self.assertRaises(ProcessInterrupted),
            ):
                case.update("2026-10-20")
            saved = universe_state.read_state(case.store)["work"]["AAA"]["mapping_advance"]
            points = saved["selection"]["points"]
            for key, value in (
                ("version", True),
                ("acquisition_fingerprint", 3),
                ("history_start", None),
                ("source_end_exclusive", "0000-15-22T00:00:00Z"),
                ("source_asof", {}),
                ("target", saved["source_end_exclusive"][:10]),
            ):
                with self.subTest(key=key), self.assertRaises(LineageError):
                    mapping_advances.validate({**saved, key: value})
            for key, value in (
                ("schema_version", True),
                ("generation", 7),
                ("store", ""),
                ("store", "relative"),
                ("symbol", 5),
                ("symbol", "../AAA"),
                ("asof", "2026-04-01"),
                ("tail_all", "bad"),
                ("tail_all", [1]),
                ("points", points[:-1]),
                ("points", [points[0], *points[:-1]]),
                ("points", [[{}, []], *points[1:]]),
                ("points", [[points[0][0], ["bad"]], *points[1:]]),
                ("comparison_asof", "2026-01-01"),
                ("lineage_generation", "a" * 64),
            ):
                with self.subTest(key=key, value=value), self.assertRaises(LineageError):
                    mapping_advances.validate({**saved, "selection": {**saved["selection"], key: value}})
            for key in ("store", "symbol", "asof", "tail_all", "points"):
                selection = dict(saved["selection"])
                del selection[key]
                with self.subTest(missing=key), self.assertRaises(LineageError):
                    mapping_advances.validate({**saved, "selection": selection})

    def test_restart_at_empty_append_uses_its_selected_receipts(self):
        for installed in (False, True):
            with self.subTest(installed=installed), fixture() as case:
                self.expansion(case)
                publish = append.publish_observed_empty_append

                def interrupt(*args):
                    if installed:
                        publish(*args)
                    raise ProcessInterrupted

                with (
                    patch.object(append, "publish_observed_empty_append", interrupt),
                    self.assertRaises(ProcessInterrupted),
                ):
                    case.update("2026-10-20")
                current = universe_state.read_state(case.store)["work"]["AAA"]
                self.assertIn("AAA", current["dependency_suffixes"])
                saved = current["mapping_advance"]
                self.assertEqual(saved["target"], "2026-10-20")
                root = case.store / "end_of_day/pricing/AAA"
                source = load_source(root, "AAA")
                if not installed:
                    generation = storage.document_digest(source)
                    for item, selected, token, target in (
                        (current, source, "different-source", "2026-10-20"),
                        (current, {**source, "acquisition_evidence_sha256": "new"}, generation, "2026-10-20"),
                        (
                            current,
                            {**source, "latest_request": {**source["latest_request"], "asof": "2026-10-16"}},
                            generation,
                            "2026-10-20",
                        ),
                        ({**current, "required_history_check": True}, source, generation, "2026-10-20"),
                        ({**current, "obligation_id": "other"}, source, generation, "2026-10-20"),
                        (current, source, generation, "2026-10-21"),
                    ):
                        self.assertIsNone(
                            mapping_advances.select(item, case.store, root, selected, token, target)
                        )

                def page(params):
                    self.assertNotIn(
                        "AAA", params["symbols"].split(","), "requested already accepted prices on restart"
                    )
                    return case.page(params)

                read = acquire.read_validator

                def validator(root, *args, **kwargs):
                    self.assertNotEqual(root.name, "AAA", "reopened the accepted replacement validator")
                    return read(root, *args, **kwargs)

                with (
                    patch.object(case.pricing, "_get", side_effect=page),
                    patch.object(acquire, "read_validator", side_effect=validator),
                ):
                    result = case.update("2026-10-20", retry_blocked=True)
                self.assertTrue(result["complete"], result.get("failures"))
                final = universe_state.read_state(case.store)["work"]["AAA"]
                self.assertEqual(final["status"], "complete")
                self.assertNotIn("mapping_advance", final)

    def test_ordinary_recovery_retains_a_newly_selected_empty_suffix_before_publication(self):
        with fixture() as case:
            self.expansion(case)

            def stop_before_suffix(params):
                if params["start"][:10] == "2026-10-17" and "AAA" in params["symbols"].split(","):
                    raise ProcessInterrupted
                return case.page(params)

            with (
                patch.object(case.pricing, "_get", side_effect=stop_before_suffix),
                self.assertRaises(ProcessInterrupted),
            ):
                case.update("2026-10-20")
            current = universe_state.read_state(case.store)["work"]["AAA"]
            self.assertIn("mapping_advance", current)
            self.assertNotIn("AAA", current.get("dependency_suffixes", {}))
            policy = WorkPolicy(
                case.store,
                storage.read_index(case.store / "end_of_day/lineage"),
                universe_state.read_state(case.store)["work"],
                [],
                "2026-10-20",
            )
            with (
                patch.object(append, "publish_observed_empty_append", side_effect=ProcessInterrupted),
                self.assertRaises(ProcessInterrupted),
            ):
                acquire.acquire_selected(
                    case.store,
                    ["AAA"],
                    "2026-10-20",
                    client=case.pricing,
                    invalidate={"AAA"},
                    evidence_fingerprints={"AAA": current["acquisition_evidence_fingerprint"]},
                    continued_mapping_advance=policy.continued_mapping_advance,
                    on_empty_suffixes=policy.accept_independent_empty_suffixes,
                )
            pending = universe_state.read_state(case.store)["work"]["AAA"]
            self.assertIn("AAA", pending.get("dependency_suffixes", {}))

            def page(params):
                self.assertNotIn("AAA", params["symbols"].split(","), "replayed a completed recovery suffix")
                return case.page(params)

            with patch.object(case.pricing, "_get", side_effect=page):
                result = case.update("2026-10-20", retry_blocked=True)
            self.assertTrue(result["complete"], result.get("failures"))

    def test_legacy_empty_receipt_requires_the_selected_full_acquisition_at_its_exact_scope(self):
        with fixture() as case:
            self.expansion(case)
            with (
                patch.object(append, "publish_observed_empty_append", side_effect=ProcessInterrupted),
                self.assertRaises(ProcessInterrupted),
            ):
                case.update("2026-10-20")
            # Previous-format workflow rows carried only the exact empty suffix.
            with closing(connect_sqlite(case.store / universe_state.STATE_FILE)) as connection, connection:
                connection.execute(
                    "UPDATE work SET body=json_remove(body,'$.mapping_advance') WHERE symbol='AAA'"
                )
            indexed = storage.read_index(case.store / "end_of_day/lineage")
            policy = WorkPolicy(
                case.store, indexed, universe_state.read_state(case.store)["work"], [], "2026-10-20"
            )
            root = case.store / "end_of_day/pricing/AAA"
            source = load_source(root, "AAA")
            generation = storage.document_digest(source)
            self.assertTrue(mapping_advances.legacy_empty(policy, "AAA", source, generation, "2026-10-20"))
            for field, value in (
                ("start", "2026-10-01T00:00:00+00:00"),
                ("end_exclusive", "2026-10-16T00:00:00+00:00"),
                ("asof", "2026-10-16"),
                ("source_adjustments", {"raw": "raw"}),
            ):
                changed = deepcopy(source)
                changed["latest_adjustment_acquisition"][field] = value
                self.assertFalse(mapping_advances.legacy_empty(policy, "AAA", changed, generation, "2026-10-20"))
            self.assertFalse(mapping_advances.legacy_empty(policy, "AAA", source, "different", "2026-10-20"))
            self.assertFalse(mapping_advances.legacy_empty(policy, "AAA", source, generation, "2026-10-21"))

            def page(params):
                self.assertNotIn(
                    "AAA", params["symbols"].split(","), "replayed the mapped history or its empty suffix"
                )
                return case.page(params)

            with patch.object(case.pricing, "_get", side_effect=page):
                result = case.update("2026-10-20", retry_blocked=True)
            self.assertTrue(result["complete"], result.get("failures"))
            self.assertEqual(load_source(root, "AAA")["latest_request"]["end_exclusive"][:10], "2026-10-20")

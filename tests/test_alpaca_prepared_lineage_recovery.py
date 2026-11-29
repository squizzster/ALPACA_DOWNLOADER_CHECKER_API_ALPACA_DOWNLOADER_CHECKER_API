"""Prepared recovery installs completed output and never replays its producer."""

import copy
import json
import unittest
from contextlib import ExitStack, contextmanager
from unittest.mock import patch

from test_alpaca_durable_maintenance import fixture, seed_group

from alpaca_end_of_day import StandaloneReader
from libs.alpaca_lineage_build import (
    assignment_handoff,
    group_engine,
    pipeline,
    prepared_recovery,
    storage,
    transform,
)
from libs.alpaca_lineage_build.contract import COMPUTATION_REVISION
from libs.alpaca_lineage_build.correlation_policy import load_authorized_policy
from libs.alpaca_lineage_build.observations import select_observations
from libs.alpaca_lineage_build.prepared_recovery import CANDIDATE_BOUNDARY
from libs.alpaca_lineage_build.retained_recovery import load_selection, recover
from libs.alpaca_pricing_download import storage as pricing_storage


def candidate_for(store):
    root = store / "end_of_day/lineage"
    index = storage.read_index(root)
    old = storage.read_receipt(root, "AAA", index)
    view = pipeline.load_pricing(store, "AAA")
    policy = load_authorized_policy()
    reports = transform.correlate(store, {"AAA": view}, {"AAA": old["evidence"]}, policy=policy)
    reports, corrections = select_observations({"AAA": view}, reports)
    assert not corrections
    # A completed producer-specific result must survive publication verbatim;
    # recalculating the ordinary candidate would lose this explanation.
    for segment in reports["AAA"]["correlated"]["segments"]:
        segment["warnings"] = [*segment.get("warnings", []), "prepared producer explanation"]
    receipt, boundaries = transform.make_publication(view, old["evidence"], reports["AAA"], old["dependencies"])
    return {
        "boundary": CANDIDATE_BOUNDARY,
        "version": 1,
        "store": str(store.absolute()),
        "members": ["AAA"],
        "policy": policy.as_report_object(),
        "computation_revision": COMPUTATION_REVISION,
        "receipt_generations": {"AAA": index["symbols"]["AAA"]["sha256"]},
        "pricing_generations": {"AAA": view.source_sha256},
        "baseline_receipts": {"AAA": old},
        "candidate_receipts": {"AAA": receipt},
        "candidate_boundaries": {"AAA": boundaries},
        "comparison": {"comparison": {"mapping_corrections": {}, "candidate_partition_complete": True}},
        "review": {"version": 1, "status": "approved", "conclusion": "Complete synthetic producer result."},
    }


class PreparedRecoveryTests(unittest.TestCase):
    def mixed(self, store):
        root = store / "end_of_day/lineage"
        index = storage.read_index(root)
        previous = {name: storage.read_receipt(root, name, index) for name in ("AAA", "BBB")}
        boundaries = {name: storage.read_boundaries(root, receipt) for name, receipt in previous.items()}
        return {
            "boundary": CANDIDATE_BOUNDARY,
            "version": 1,
            "store": str(store.absolute()),
            "members": ["AAA", "BBB"],
            "policy": load_authorized_policy().as_report_object(),
            "computation_revision": COMPUTATION_REVISION,
            "receipt_generations": {name: index["symbols"][name]["sha256"] for name in previous},
            "pricing_generations": {name: receipt["source_sha256"] for name, receipt in previous.items()},
            "baseline_receipts": previous,
            "baseline_boundaries": boundaries,
            "candidate_receipts": {"AAA": copy.deepcopy(previous["AAA"])},
            "candidate_boundaries": {"AAA": {}},
            "unchanged_sources": {"BBB": index["symbols"]["BBB"]["sha256"]},
            "comparison": {"comparison": {"mapping_corrections": {}, "candidate_partition_complete": True}},
            "review": {
                "version": 1,
                "status": "approved",
                "conclusion": "One completed output with an unchanged selected peer.",
            },
        }

    def test_disjoint_completed_labels_rebind_without_mutating_baseline_or_replanning(self):
        from libs.alpaca_lineage_build import dated_labels, duplicate_assignments, label_updates

        with fixture() as case:
            store = seed_group(case)
            value = self.mixed(store)
            baseline = label_updates.stamp(
                value["baseline_receipts"],
                {name: receipt["evidence"] for name, receipt in value["baseline_receipts"].items()},
                ({}, []),
            )
            value["baseline_receipts"] = baseline
            candidate = copy.deepcopy(baseline["AAA"])
            kind = next(iter(candidate["boundaries"]))
            document = copy.deepcopy(value["baseline_boundaries"]["AAA"][kind])
            document["new_prepared_artifact"] = True
            generation = storage.document_digest(document)
            candidate["boundaries"][kind] = {**candidate["boundaries"][kind], "sha256": generation}
            candidate["assignment_handoffs"][kind] = assignment_handoff.produce(document, generation)
            value["candidate_receipts"] = {"AAA": candidate}
            value["candidate_boundaries"] = {"AAA": {kind: document}}
            before = copy.deepcopy(baseline)
            with (
                patch.object(dated_labels, "plan", side_effect=AssertionError("completed labels replayed")),
                patch.object(
                    duplicate_assignments,
                    "bind_retained_labels",
                    wraps=duplicate_assignments.bind_retained_labels,
                ) as bind,
            ):
                accepted = prepared_recovery.accept_candidate(value, store)
            self.assertEqual(1, bind.call_count)
            self.assertEqual(before, baseline)
            self.assertIsNot(baseline["BBB"], accepted.prepared.receipts["BBB"])
            assignments = {name: receipt["boundaries"] for name, receipt in accepted.prepared.receipts.items()}
            for name, receipt in accepted.prepared.receipts.items():
                self.assertEqual(assignments, receipt["dated_label_completion"]["assignments"])
                self.assertEqual(baseline[name]["dated_label_plan"], receipt["dated_label_plan"])
                self.assertEqual(baseline[name]["correlation_policy"], receipt["correlation_policy"])
            invalid = copy.deepcopy(value)
            public_id = candidate["identity_memberships"][0]["security_id"]
            invalid["candidate_receipts"]["AAA"]["dated_label_plan"]["reasons"] = [{"public_id": public_id}]
            with self.assertRaisesRegex(ValueError, "intersects"):
                prepared_recovery.accept_candidate(invalid, store)

    def test_borrowed_peer_and_accepted_selection_keep_completed_provenance(self):
        from libs.alpaca_lineage_build.correlation_policy import load_policy
        from libs.alpaca_lineage_build.retained_recovery import RECOVERY_BOUNDARY, accept_selection
        from libs.alpaca_lineage_debug.policy import DEFAULT_POLICY

        with fixture() as case:
            store = seed_group(case)
            value = self.mixed(store)
            peer = value["baseline_receipts"]["BBB"]
            peer["correlation_policy"] = load_policy(
                DEFAULT_POLICY.with_name("alpaca_security_correlation_v107_legacy_policy.yaml")
            ).provenance()
            peer["versions"] = {
                **peer["versions"],
                "correlation": 107,
                "correlation_policy_sha256": peer["correlation_policy"]["semantic_sha256"],
            }
            accepted = accept_selection(
                {
                    "schema_version": 1,
                    "boundary": RECOVERY_BOUNDARY,
                    "store": value["store"],
                    "correlation_policy_sha256": value["policy"]["semantic_sha256"],
                    "groups": [
                        {
                            "members": value["members"],
                            "pricing_generations": value["pricing_generations"],
                            "receipt_generations": value["receipt_generations"],
                        }
                    ],
                },
                store,
            )
            with (
                patch.object(
                    prepared_recovery, "accept_selection", side_effect=AssertionError("scope accepted again")
                ),
                patch.object(
                    assignment_handoff,
                    "_valid_run",
                    side_effect=AssertionError("borrowed choices checked again"),
                ),
            ):
                selected = prepared_recovery.accept_candidate(value, store, selection=accepted)
            self.assertIs(peer, selected.prepared.receipts["BBB"])
            self.assertEqual(107, selected.prepared.receipts["BBB"]["versions"]["correlation"])
            self.assertEqual({}, selected.prepared.boundaries["BBB"])
            self.assertEqual(("BBB",), selected.prepared.unchanged_sources)
            for field in ("unchanged_sources", "pricing_generations", "receipt_generations"):
                altered = copy.deepcopy(value)
                altered[field]["BBB"] = "a" * 64
                with self.assertRaises(RuntimeError):
                    prepared_recovery.accept_candidate(altered, store, selection=accepted)
            altered = copy.deepcopy(value)
            altered["candidate_receipts"]["BBB"] = peer
            with self.assertRaises(RuntimeError):
                prepared_recovery.accept_candidate(altered, store, selection=accepted)

    def test_borrowed_peer_journal_restart_and_retry_preserve_its_decisions(self):
        from libs.alpaca_lineage_build import research_admission
        from libs.alpaca_lineage_build.correlation_policy import load_policy
        from libs.alpaca_lineage_debug.policy import DEFAULT_POLICY

        class Interrupted(BaseException):
            pass

        with fixture() as case:
            store = seed_group(case)
            value = self.mixed(store)
            peer = value["baseline_receipts"]["BBB"]
            peer["correlation_policy"] = load_policy(
                DEFAULT_POLICY.with_name("alpaca_security_correlation_v107_legacy_policy.yaml")
            ).provenance()
            peer["versions"] = {
                **peer["versions"],
                "correlation": 107,
                "correlation_policy_sha256": peer["correlation_policy"]["semantic_sha256"],
            }
            peer["research_admission"] = {"legacy": "inspectable completed provenance"}
            # Install the synthetic retained peer fixture under its actual old
            # provenance before selecting the mixed prepared operation.
            root = store / "end_of_day/lineage"
            index = storage.read_index(root)
            generation = storage.document_digest(peer)
            storage.atomic_json(root / "BBB/lineage.manifest.json", peer, compare=False)
            storage._update_index(
                root,
                {
                    "BBB": {
                        **index["symbols"]["BBB"],
                        "sha256": generation,
                        "correlation_policy": peer["correlation_policy"],
                        "versions": peer["versions"],
                    }
                },
            )
            value["receipt_generations"]["BBB"] = generation
            value["unchanged_sources"]["BBB"] = generation
            path = self.save(store, value)
            selection = load_selection(path, store)
            with (
                self.no_replay(),
                patch.object(storage, "_install", side_effect=Interrupted),
                patch.object(
                    research_admission,
                    "require_canonical_applicability",
                    side_effect=AssertionError("closed peer provenance reopened"),
                ),
            ):
                with self.assertRaises(Interrupted):
                    recover(store, None, selection=selection)
            selection = load_selection(path, store)
            with self.no_replay():
                result = recover(store, None, selection=selection)
            self.assertTrue(result["complete"], result)
            root = store / "end_of_day/lineage"
            current = storage.read_receipt(root, "BBB", storage.read_index(root))
            for field in (
                "correlation_policy",
                "versions",
                "boundaries",
                "identity_memberships",
                "serving_ownership",
                "research_admission",
            ):
                self.assertEqual(peer[field], current[field])
            selection = load_selection(path, store)
            with (
                self.no_replay(),
                patch.object(pipeline, "_current_sources", side_effect=AssertionError("completed peer reread")),
                patch.object(storage, "publish", side_effect=AssertionError("completed group republished")),
            ):
                again = recover(store, None, selection=selection)
            self.assertEqual(1, again["previously_completed_groups"])

    def save(self, store, value):
        path = store.parent / "prepared.json"
        path.write_text(json.dumps(value))
        return path

    @contextmanager
    def no_replay(self):
        with ExitStack() as stack:
            for owner, name in (
                (pipeline, "load_pricing"),
                (pipeline, "correlate"),
                (pipeline, "select_observations"),
                (group_engine, "make_publication"),
                (pipeline, "download_pricing"),
                (pipeline, "acquire"),
                (pipeline, "local_symbols"),
                (transform, "make_publication"),
                (assignment_handoff, "produce"),
                (assignment_handoff, "comparison"),
                (assignment_handoff, "_valid_run"),
                (pricing_storage, "read_validator"),
                (pricing_storage, "publish"),
                (storage, "selected_document"),
            ):
                stack.enter_context(patch.object(owner, name, side_effect=AssertionError(name)))
            yield

    def test_prepared_output_reaches_reader_and_retry_skips_completed_work(self):
        with fixture() as case:
            value = candidate_for(case.store)
            path = self.save(case.store, value)
            selection = load_selection(path, case.store)
            with self.no_replay():
                result = recover(case.store, None, selection=selection)
            self.assertTrue(result["complete"], result)
            self.assertEqual(result["published_prepared_groups"], 1)
            self.assertEqual(result["recomputed_groups"], 0)
            root = case.store / "end_of_day/lineage"
            index = storage.read_index(root)
            receipt = storage.read_receipt(root, "AAA", index)
            boundaries = storage.read_boundaries(root, receipt)
            for document in boundaries.values():
                for view in document["adjustments"]:
                    for segment in view["segments"]:
                        if segment["branch"] == "correlated":
                            self.assertIn("prepared producer explanation", segment["warnings"])
            reader = StandaloneReader(case.store)
            pid = reader.resolve_ticker("AAA")["matches"][0]["public_id"]
            history = reader.get_histories("AAA", public_id=pid)
            self.assertTrue(history)
            selection = load_selection(path, case.store)
            with (
                self.no_replay(),
                patch.object(
                    pipeline, "_current_sources", side_effect=AssertionError("completed source reread")
                ),
                patch.object(storage, "publish", side_effect=AssertionError("completed output republished")),
            ):
                repeated = recover(case.store, None, selection=selection)
            self.assertTrue(repeated["complete"], repeated)
            self.assertEqual(repeated["previously_completed_groups"], 1)
            self.assertEqual(repeated["published_prepared_groups"], 0)

    def test_unchanged_references_carry_their_already_read_assignments(self):
        with fixture() as case:
            value = candidate_for(case.store)
            root = case.store / "end_of_day/lineage"
            prior = value["baseline_receipts"]["AAA"]
            from libs.alpaca_lineage_build.source_work import assignment_documents

            accepted = assignment_documents(root, prior, {})
            kind = "completed_years"
            receipt = value["candidate_receipts"]["AAA"]
            receipt["boundaries"][kind] = prior["boundaries"][kind]
            receipt["assignment_handoffs"][kind] = prior["assignment_handoffs"][kind]
            value["candidate_boundaries"]["AAA"].pop(kind, None)
            value["baseline_boundaries"] = {"AAA": accepted}
            path = self.save(case.store, value)
            selection = load_selection(path, case.store)
            with self.no_replay():
                result = recover(case.store, None, selection=selection)
            self.assertTrue(result["complete"], result)
            self.assertEqual(1, result["published_prepared_groups"])

    def test_journal_restart_before_and_after_install_retains_completed_construction(self):
        class Interrupted(BaseException):
            pass

        for after in (False, True):
            with self.subTest(after_install=after), fixture() as case:
                path = self.save(case.store, candidate_for(case.store))
                selection = load_selection(path, case.store)
                install = storage._install

                def interrupt(*args, **kwargs):
                    if after:
                        install(*args, **kwargs)
                    raise Interrupted()

                with self.no_replay(), patch.object(storage, "_install", side_effect=interrupt):
                    with self.assertRaises(Interrupted):
                        recover(case.store, None, selection=selection)
                # A fresh invocation accepts the transport schema once. Recovery
                # then consumes the frozen journal, including prepared projections.
                selection = load_selection(path, case.store)
                with self.no_replay():
                    result = recover(case.store, None, selection=selection)
                self.assertTrue(result["complete"], result)
                self.assertEqual(result["published_prepared_groups"], 0)
                self.assertEqual(result["previously_completed_groups"], 1)

    def test_changed_selector_mapping_and_policy_reject_before_producer_work(self):
        for change in ("receipt", "pricing", "membership", "mapping", "policy"):
            with self.subTest(change=change), fixture() as case:
                value = candidate_for(case.store)
                if change == "policy":
                    value["policy"]["semantic_sha256"] = "a" * 64
                    value["candidate_receipts"]["AAA"]["correlation_policy"]["semantic_sha256"] = "a" * 64
                path = self.save(case.store, value)
                selection = load_selection(path, case.store)
                index = storage.read_index(case.store / "end_of_day/lineage")
                entry = index["symbols"]["AAA"]
                if change == "receipt":
                    entry["sha256"] = "a" * 64
                elif change == "pricing":
                    entry["source_sha256"] = "a" * 64
                elif change == "membership":
                    entry["group_members"] = ["AAA", "BBB"]
                select_sources = pipeline._current_sources

                def changed_mapping(*args, **kwargs):
                    sources = select_sources(*args, **kwargs)
                    sources["AAA"]["latest_request"]["asof"] = "2026-10-01"
                    return sources

                with (
                    self.no_replay(),
                    patch.object(storage, "refresh_index", return_value=index),
                    patch.object(pipeline, "_current_sources", side_effect=changed_mapping)
                    if change == "mapping"
                    else ExitStack(),
                    patch.object(storage, "publish", side_effect=AssertionError("stale publication")),
                ):
                    with self.assertRaisesRegex(RuntimeError, "changed"):
                        recover(case.store, None, selection=selection)

    def test_incomplete_or_unreviewed_output_fails_without_reconstruction(self):
        for change in ("unreviewed", "missing_source", "missing_projection", "mapping_correction"):
            with self.subTest(change=change), fixture() as case:
                value = candidate_for(case.store)
                if change == "unreviewed":
                    value.pop("review")
                elif change == "missing_source":
                    value["candidate_receipts"] = {}
                elif change == "missing_projection":
                    value["candidate_receipts"]["AAA"]["assignment_handoffs"]["completed_years"].pop(
                        "_projection"
                    )
                else:
                    value["comparison"]["comparison"]["mapping_corrections"] = {"AAA": {}}
                with self.assertRaises(RuntimeError):
                    load_selection(self.save(case.store, copy.deepcopy(value)), case.store)

    def test_prepared_publication_and_serving_select_source_once(self):
        from collections import Counter

        import alpaca_end_of_day.standalone as standalone

        with fixture() as case:
            selection = load_selection(self.save(case.store, candidate_for(case.store)), case.store)
            reads = Counter()
            read = pricing_storage.read_artifact
            digest = standalone.document_digest

            def no_source_digest(value):
                if value.get("boundary") == "alpaca_standalone_pricing_source":
                    raise AssertionError("source digest repeated")
                return digest(value)

            def once(path, *args, **kwargs):
                if path.name == "source.manifest.json":
                    reads[str(path)] += 1
                    self.assertEqual(1, reads[str(path)], "accepted source selector read again")
                return read(path, *args, **kwargs)

            with (
                self.no_replay(),
                patch.object(pricing_storage, "read_artifact", side_effect=once),
                patch.object(standalone, "document_digest", side_effect=no_source_digest),
            ):
                result = recover(case.store, None, selection=selection)
            self.assertTrue(result["complete"], result)
            self.assertEqual([1], list(reads.values()))

    def test_source_carry_requires_same_selector_and_operation(self):
        from libs.alpaca_lineage_build.recovery_handoffs import operation, remember_source, selected_source

        with fixture() as case:
            root = case.store / "end_of_day/pricing/AAA"
            source = pricing_storage.load_source(root, "AAA")
            generation = storage.document_digest(source)
            with operation(case.store):
                remember_source(case.store, "AAA", source, generation)
                with patch.object(pricing_storage, "load_source", side_effect=AssertionError("source reread")):
                    self.assertEqual((source, generation), selected_source(case.store, "AAA"))
                path = root / "source.manifest.json"
                replacement = root / "source.replacement.json"
                replacement.write_text(json.dumps({**source, "changed_selector_fixture": True}))
                replacement.replace(path)
                self.assertIsNone(selected_source(case.store, "AAA"))
                import alpaca_end_of_day.standalone as standalone

                with patch.object(standalone, "load_source", wraps=standalone.load_source) as load:
                    with self.assertRaisesRegex(RuntimeError, "lineage awaits changed pricing"):
                        StandaloneReader(case.store).get_generation("AAA")
                self.assertEqual(1, load.call_count)
            self.assertIsNone(selected_source(case.store, "AAA"))

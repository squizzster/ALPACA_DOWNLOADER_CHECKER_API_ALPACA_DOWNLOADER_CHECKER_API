"""Producer acceptances cross JSON without replaying their completed work."""

import json
import unittest
from dataclasses import fields
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from libs.alpaca_lineage_build.assignment_handoff import _FrozenDict
from libs.alpaca_lineage_build.source_choice_handoff import AcceptedSourceBundles
from libs.alpaca_pipeline.codec import DATACLASSES, Decoder, Encoder, HandoffError
from libs.alpaca_pricing_download.adaptive import CompletedAdjustments
from libs.alpaca_pricing_download.endpoints import Endpoints, EndpointSelection, HistoryComparison
from libs.alpaca_pricing_download.full_publication import FullPublicationAcceptance


def roundtrip(value):
    encoder = Encoder()
    selected = encoder.encode(value)
    objects, selected = json.loads(json.dumps([encoder.objects, selected]))
    return Decoder(objects).decode(selected)


class PipelineCodecTests(unittest.TestCase):
    def test_canonical_rules_cross_transport_without_recompilation_or_execution(self):
        from libs.alpaca_end_of_day_security_correlation.row_correlation import RowCorrelationRule
        from libs.alpaca_lineage_build.correlation_policy import load_authorized_policy

        policy = load_authorized_policy()
        with patch(
            "libs.alpaca_lineage_build.correlation_policy.compile_policy_document",
            side_effect=AssertionError("transport recompiled policy"),
        ):
            restored = roundtrip(policy)
        self.assertEqual(restored, policy)
        for before, after in zip(policy.row_rules, restored.row_rules, strict=True):
            self.assertIs(after, before)
        # Matching the registered name does not permit substituting executable
        # behavior or carrying a caller-authored rule through the boundary.
        existing = policy.row_rules[0]
        with self.assertRaisesRegex(HandoffError, "unregistered policy rule"):
            roundtrip(RowCorrelationRule(existing.name, lambda context: None))

    def test_complete_pricing_acceptances_keep_values_scope_and_aliases(self):
        row = ("2026-11-06T21:00:00Z", "1", "1", "1", "1", "1", "1", "1")
        comparison = HistoryComparison("unchanged", (), (row,))
        selection = EndpointSelection(
            "/synthetic",
            "AAA",
            "generation",
            "2026-11-11",
            "2026-11-10",
            (row,),
            comparison=comparison,
            lineage_generation="receipt-generation",
            comparison_mappings=(("2026-11-06", "2026-11-09", "owner", "asset"),),
        )
        publication = FullPublicationAcceptance(
            Path("/synthetic"),
            "AAA",
            "generation",
            "2016-01-04",
            "2026-11-10",
            "2026-11-11",
            row,
            row,
            (row,),
            None,
            None,
        )
        restored = roundtrip([selection, comparison, publication])
        self.assertEqual(restored, [selection, comparison, publication])
        self.assertIs(restored[0].comparison, restored[1])
        self.assertIs(restored[1].live_all[0], restored[2].first_all)

    def test_completed_derived_values_do_not_recalculate(self):
        now = datetime(2026, 11, 11, tzinfo=timezone.utc)
        accepted = CompletedAdjustments("AAA", now, now, "2026-11-10", (), (), (), "all_equal", False)
        endpoints = Endpoints({"all": ()}, tail_all=())
        for name, value in {
            "views": {"all": ()},
            "endpoints": endpoints,
            "extent": (None, None),
            "proof": {"accepted": True},
        }.items():
            object.__setattr__(accepted, name, value)
        with (
            patch(
                "libs.alpaca_pricing_download.adaptive.endpoints_of",
                side_effect=AssertionError("repeated endpoints"),
            ),
            patch(
                "libs.alpaca_pricing_download.adaptive.session_extent",
                side_effect=AssertionError("repeated extent"),
            ),
        ):
            restored, restored_endpoints = roundtrip([accepted, endpoints])
            self.assertIs(restored.endpoints, restored_endpoints)
            self.assertEqual(restored.extent, (None, None))
            self.assertEqual(restored.proof, {"accepted": True})
            self.assertEqual(restored.endpoints.tail_all, ())

    def test_uncomputed_derivations_stay_uncomputed(self):
        now = datetime(2026, 11, 11, tzinfo=timezone.utc)
        accepted = CompletedAdjustments("AAA", now, now, "2026-11-10", (), (), (), "all_equal", False)
        with patch(
            "libs.alpaca_pricing_download.adaptive.endpoints_of",
            side_effect=AssertionError("transport calculated endpoints"),
        ):
            restored = roundtrip(accepted)
        self.assertNotIn("endpoints", restored.__dict__)
        self.assertNotIn("views", restored.__dict__)

    def test_accepted_bundle_extra_acceptance_is_carried(self):
        observations = _FrozenDict({"accepted": ("exact",)})
        accepted = AcceptedSourceBundles(
            {"version": 1, "revision_id": "selected", "identities": {}}, observations
        )
        restored, body = roundtrip([accepted, observations])
        self.assertIs(restored.observations, body)
        self.assertEqual(restored, accepted)

    def test_all_allowlisted_dataclass_records_restore_without_unknown_types(self):
        # These values exercise transport, not owning domain validation.
        for name, cls in DATACLASSES.items():
            with self.subTest(name=name):
                values = {field.name: None for field in fields(cls)}
                if name == "PreparedCandidate":
                    values.update(receipts={}, previous={}, policy={})
                value = cls(**values)
                self.assertEqual(roundtrip(value), value)

    def test_completed_provider_evidence_restores_acceptance_without_guard_or_constructor(self):
        from libs.alpaca_security_lineage.inference_evidence import ProviderEvidence, accept_provider_evidence

        accepted = accept_provider_evidence({"corporate_actions": [], "asset_lookups": []})
        with (
            patch(
                "libs.alpaca_security_lineage.inference_evidence.reject_assertions",
                side_effect=AssertionError("repeated guard"),
            ),
            patch.object(ProviderEvidence, "__init__", side_effect=AssertionError("constructor replay")),
        ):
            restored, alias = roundtrip([accepted, accepted])
        self.assertIs(restored, alias)
        self.assertIsInstance(restored, ProviderEvidence)
        self.assertEqual(restored, accepted)

    def test_unknown_producer_type_fails_closed(self):
        with self.assertRaisesRegex(HandoffError, "unsupported handoff value"):
            roundtrip(object())

    def test_active_fact_container_tags_are_not_decoder_capabilities(self):
        for kind in ("fact_mapping", "fact_list", "accepted_facts", "EventProjection", "MarketPlan"):
            with self.subTest(kind=kind), self.assertRaisesRegex(HandoffError, "unknown handoff record kind"):
                Decoder([{"kind": kind, "items": []}]).decode({"ref": 0})

    def test_accepted_fact_container_cannot_be_disguised_as_completed_transport(self):
        from libs.alpaca_security_lineage.event_supplements import _AcceptedSupplements

        with self.assertRaisesRegex(HandoffError, "research assertion containers"):
            roundtrip(_AcceptedSupplements([{"authored": True}]))


class PipelineStateCapabilityTests(unittest.TestCase):
    def context(self):
        from libs.alpaca_lineage_build.context import OperationContext

        with patch("libs.alpaca_lineage_build.context.validate_version"):
            return OperationContext("/synthetic")

    def evidence(self):
        from libs.alpaca_lineage_build.metadata import EvidenceClient
        from libs.alpaca_pipeline.evidence import _FIELDS

        result = object.__new__(EvidenceClient)
        for name in _FIELDS:
            setattr(result, name, {})
        return result

    def test_selected_empty_dependency_survives_stage_transport(self):
        from libs.alpaca_lineage_build.contract import LineageError
        from libs.alpaca_lineage_build.work_contract import WorkPolicy
        from libs.alpaca_pipeline.state import export_state, import_state

        context = self.context()
        policy = WorkPolicy(context.store, {"symbols": {}}, {}, [], "2026-10-20", context=context)
        policy.empty_suffixes.add(("PEER", "a" * 64, "2026-10-20"))
        encoder = Encoder()
        document = export_state(context, policy, encoder.encode)
        objects, document = json.loads(json.dumps([encoder.objects, document]))
        with patch.object(WorkPolicy, "__init__", side_effect=AssertionError("reselected workflow")):
            _, restored = import_state(context.store, document, Decoder(objects).decode)
            self.assertEqual(policy.empty_suffixes, restored.empty_suffixes)
            del document["policy"]["empty_suffixes"]
            with self.assertRaisesRegex(LineageError, "incomplete work policy"):
                import_state(context.store, document, Decoder(objects).decode)

    def test_generation_bound_recovery_caches_cross_without_calculation(self):
        from libs.alpaca_pipeline.state import export_state, import_state

        context, evidence = self.context(), self.evidence()
        metadata = {"evidence": "already accepted"}
        context.sourced_operations[evidence] = {
            "metadata": {("AAA", "generation", False): metadata},
            "pricing_prefix": {("generation", "receipt"): (None, (True, True))},
            "source_work": {"metadata": {}, "plans": {}},
        }
        encoder = Encoder()
        document = export_state(context, None, encoder.encode, evidence=evidence)
        objects, document = json.loads(json.dumps([encoder.objects, document]))
        with (
            patch(
                "libs.alpaca_lineage_build.context.validate_version", side_effect=AssertionError("revalidated")
            ),
            patch(
                "libs.alpaca_lineage_build.selection.DependencyGraph.update",
                side_effect=AssertionError("recalculated graph"),
            ),
        ):
            restored, _ = import_state("/synthetic", document, Decoder(objects).decode, evidence=evidence)
        self.assertEqual(restored.sourced_operations[evidence], context.sourced_operations[evidence])

    def test_completed_identity_caches_bind_restored_producer_objects(self):
        from libs.alpaca_pipeline.state import export_state, import_state

        context, evidence = self.context(), self.evidence()
        report, prior = {"accepted": True}, {"prior": True}
        evidence.retained_symbols = {"AAA": report}
        context.index = {"held": prior}
        context.sourced_operations[evidence] = {
            "metadata": {("AAA", "generation", False): report, ("PRIOR", "generation", False): prior},
            "source_work": {
                "owner_applicability": {("AAA", id(prior), id(report)): True},
                "donor_grid_ids": {("AAA", "generation", id(prior), ()): {"public-id"}},
                "completed_source_work": {
                    ("policy", (("AAA", "/synthetic", "generation", id(prior), id(report)),), ()): {
                        "controls": (),
                        "evidence": {id(report): report},
                        "outputs": {"complete": True},
                    }
                },
            },
        }
        encoder = Encoder()
        document = export_state(context, None, encoder.encode, evidence=evidence)
        objects, document = json.loads(json.dumps([encoder.objects, document]))
        restored, _ = import_state("/synthetic", document, Decoder(objects).decode, evidence=evidence)
        held = restored.sourced_operations[evidence]
        restored_report = held["metadata"]["AAA", "generation", False]
        restored_prior = held["metadata"]["PRIOR", "generation", False]
        self.assertTrue(
            held["source_work"]["owner_applicability"]["AAA", id(restored_prior), id(restored_report)]
        )
        scope = ("policy", (("AAA", "/synthetic", "generation", id(restored_prior), id(restored_report)),), ())
        completed = held["source_work"]["completed_source_work"][scope]
        self.assertIs(completed["evidence"][id(restored_report)], restored_report)
        self.assertEqual(completed["outputs"], {"complete": True})

    def test_missing_identity_reference_fails_closed(self):
        from libs.alpaca_lineage_build.contract import LineageError
        from libs.alpaca_pipeline.state import export_state

        context, evidence = self.context(), self.evidence()
        context.sourced_operations[evidence] = {
            "source_work": {"owner_applicability": {("AAA", "receipt", 123456789): True}}
        }
        with self.assertRaisesRegex(LineageError, "lost its held producer object"):
            export_state(context, None, Encoder().encode, evidence=evidence)

    def test_unknown_sourced_cache_cannot_silently_disappear(self):
        from libs.alpaca_lineage_build.contract import LineageError
        from libs.alpaca_pipeline.state import export_state

        context, evidence = self.context(), self.evidence()
        context.sourced_operations[evidence] = {"future_producer": {}}
        with self.assertRaisesRegex(LineageError, "unsupported sourced-operation cache"):
            export_state(context, None, Encoder().encode, evidence=evidence)


class PipelineObservedErrorTests(unittest.TestCase):
    def test_lineage_recovery_requirement_keeps_its_type_and_classification(self):
        from libs.alpaca_lineage_build.contract import RecoveryRequired, failure_outcome

        original = RuntimeError("selected lineage work cannot continue")
        original.__cause__ = RecoveryRequired("missing contribution dates; owning recovery required")
        restored = roundtrip(original)
        self.assertIsInstance(restored.__cause__, RecoveryRequired)
        self.assertEqual(failure_outcome(original), failure_outcome(restored))
        self.assertEqual("recovery_required", failure_outcome(restored)["outcome"])

    def test_http_failure_keeps_domain_status_and_closed_transport(self):
        from urllib.error import HTTPError, URLError

        from libs.alpaca_pricing_download.contract import failure_outcome

        transport = HTTPError("https://example.invalid", 503, "unavailable", None, None)
        original = URLError(transport)
        original.__cause__ = transport
        restored = roundtrip(original)
        self.assertIsInstance(restored, URLError)
        self.assertIsInstance(restored.reason, HTTPError)
        self.assertIs(restored.reason, restored.__cause__)
        self.assertEqual(failure_outcome(restored), failure_outcome(original))
        self.assertTrue(restored.reason.fp is None or restored.reason.fp.closed)

    def test_domain_failure_preserves_classification_and_evidence(self):
        from libs.alpaca_pricing_download.contract import (
            BarsSymbolUnavailable,
            InitialPricingUnavailable,
            failure_outcome,
        )
        from libs.alpaca_pricing_download.failures import AcquisitionFailure, RetainedAcquisitionError

        rejected = BarsSymbolUnavailable("AAA", 400)
        initial = InitialPricingUnavailable({"start": "2026-11-01"}, rejected)
        initial.__cause__ = rejected
        failures = [
            rejected,
            initial,
            RetainedAcquisitionError(AcquisitionFailure("http_error", 503, "failed", symbol="AAA")),
        ]
        for error in failures:
            with self.subTest(error=type(error).__name__):
                restored = roundtrip(error)
                self.assertEqual(failure_outcome(restored), failure_outcome(error))


class PipelineSourcePlanTests(unittest.TestCase):
    def test_researched_source_recipes_fail_before_stage_restoration(self):
        from libs.alpaca_lineage_build.contract import LineageError
        from libs.alpaca_pipeline.source_state import export_sourced, require_generic_sourced

        for recipe in ("documented_plans", "market_plans", "recapitalization_plans", "documented_continuities"):
            value = {"source_work": {recipe: {"bound": {"authored": True}}}}
            with self.subTest(recipe=recipe):
                with self.assertRaisesRegex(LineageError, "research recipe"):
                    export_sourced(value, roots=())
                with self.assertRaisesRegex(LineageError, "research recipe"):
                    require_generic_sourced(value)

    def test_source_plan_cannot_restore_active_documented_membership(self):
        from libs.alpaca_lineage_build.contract import LineageError
        from libs.alpaca_lineage_build.source_work_contract import SourceWorkPlan

        plan = SourceWorkPlan({}, {}, {}, {}, {}, {}, {}, False, documented_membership={"owners": []})
        with self.assertRaisesRegex(LineageError, "research recipe"):
            roundtrip(plan)
        encoder = Encoder()
        clean = SourceWorkPlan({}, {}, {}, {}, {}, {}, {}, False)
        reference = encoder.encode(clean)
        encoder.objects[reference["ref"]]["fields"]["documented_membership"] = encoder.encode({"owners": []})
        with self.assertRaisesRegex(LineageError, "research recipe"):
            Decoder(encoder.objects).decode(reference)

    def test_completed_plan_projection_keys_and_adapter_decisions_cross(self):
        from libs.alpaca_lineage_build.pricing import MetadataSourceControl
        from libs.alpaca_lineage_build.source_work import SourceWorkPlan
        from libs.alpaca_pipeline.source_state import export_sourced

        evidence, previous = {"metadata": "accepted"}, {"receipt": "accepted"}
        memberships, documented = {"asset": {"public_id": "held"}}, None
        projection_key = ("/synthetic", "AAA", "receipt", "generation", id(memberships), id(documented), False)
        plan = SourceWorkPlan(
            {"AAA": "A"},
            memberships,
            {},
            {},
            {},
            {},
            {},
            True,
            documented_membership=documented,
            closed_report_projections={projection_key: {"complete": True}},
        )
        control = MetadataSourceControl("/synthetic", "AAA", {}, "generation", {}, previous)
        control.observation_instant_keys = {"held": datetime(2026, 11, 11, tzinfo=timezone.utc)}
        control._accepted_binding_applies = True
        control.accepted_common_routes = ({"route": "accepted"},)
        bound = (("AAA", id(evidence)),)
        market_key = (bound, (("AAA", "/synthetic", "generation", "receipt"),))
        cache = {
            "source_work": {
                "plans": {market_key: plan},
                "completed_source_work": {
                    ("policy", (("AAA", "/synthetic", "generation", "receipt", id(evidence)),), ()): {
                        "controls": (control,),
                        "evidence": {id(evidence): evidence},
                    }
                },
            }
        }
        packed = export_sourced(cache, roots=(evidence, previous))
        restored, restored_evidence = roundtrip([packed, evidence])
        plans = restored["source_work"]["plans"]
        restored_plan = plans[
            ((("AAA", id(restored_evidence)),), (("AAA", "/synthetic", "generation", "receipt"),))
        ]
        key = (
            "/synthetic",
            "AAA",
            "receipt",
            "generation",
            id(restored_plan.memberships),
            id(restored_plan.documented_membership),
            False,
        )
        self.assertEqual(restored_plan.closed_report_projections[key], {"complete": True})
        scope = ("policy", (("AAA", "/synthetic", "generation", "receipt", id(restored_evidence)),), ())
        restored_control = restored["source_work"]["completed_source_work"][scope]["controls"][0]
        self.assertTrue(restored_control._accepted_binding_applies)
        self.assertEqual(restored_control.observation_instant_keys, control.observation_instant_keys)
        self.assertEqual(restored_control.accepted_common_routes, ({"route": "accepted"},))

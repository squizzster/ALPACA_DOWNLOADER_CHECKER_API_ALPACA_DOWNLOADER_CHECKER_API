"""Shared two-phase correlation policy evaluator and whitelisted profiles."""

import hashlib
import json
from dataclasses import replace
from os.path import abspath
from typing import Any

from libs.alpaca_end_of_day_security_correlation.closed_departure import (
    DATED_CURRENT_ANCHOR_VERSION,
    OBSERVED_CURRENT_SESSION_VERSION,
    PRIOR_CLAIM_VERSION,
    RESUMED_CURRENT_SOURCE_VERSION,
    SPLIT_CONTINUITY_VERSION,
    SPLIT_SUFFIX_VERSION,
    TERMINAL_DEPARTURE_VERSION,
)
from libs.alpaca_end_of_day_security_correlation.correlation import (
    build_security_correlation_report,
)
from libs.alpaca_end_of_day_security_correlation.due_bill_cash import VERSION as DUE_BILL_CASH_VERSION
from libs.alpaca_end_of_day_security_correlation.former_ticker import VERSION as FORMER_TICKER_VERSION
from libs.alpaca_end_of_day_security_correlation.former_ticker import complete_source_scope
from libs.alpaca_end_of_day_security_correlation.mapped_rename_chain import (
    BOUNDED_RENAME_PREFIX_VERSION,
    SPLIT_ADJUSTED_RENAME_PREFIX_VERSION,
)
from libs.alpaca_end_of_day_security_correlation.name_change import (
    BOUNDED_ENTRY_SAME_SYMBOL_HANDOFF_CORRELATION_VERSION,
    CLOSED_SUCCESSOR_PROCESSING_DATE_VERSION,
    COMPLETE_CERTIFICATE_CONFLICT_CORRELATION_VERSION,
    COMPLETED_EVENT_SCOPE_CORRELATION_VERSION,
    EARLY_SUCCESSOR_SOURCE_BRIDGE_CORRELATION_VERSION,
    EXACT_SAME_SYMBOL_HANDOFF_CORRELATION_VERSION,
    EXTENDED_COMPONENT_HANDOFF_CORRELATION_VERSION,
    HISTORICAL_SUCCESSOR_SEAM_VERSION,
    INTERNAL_COMPONENT_HANDOFF_CORRELATION_VERSION,
    MAIN_COMPONENT_ARRIVAL_CORRELATION_VERSION,
    PARTIAL_SHARED_UUID_SUFFIX_CORRELATION_VERSION,
    POST_PADDING_SHARED_UUID_SUFFIX_CORRELATION_VERSION,
    PRE_ENTRY_AND_COMPONENT_HANDOFF_CORRELATION_VERSION,
    PROCESSING_DATE_SUCCESSOR_SEAM_CORRELATION_VERSION,
    SINGLE_SESSION_SHARED_UUID_HISTORY_CORRELATION_VERSION,
    SPLIT_ADJUSTED_POST_PADDING_ALIAS_CORRELATION_VERSION,
    TERMINAL_CARRY_FORWARD_EXCLUSION_CORRELATION_VERSION,
)
from libs.alpaca_end_of_day_security_correlation.ownership_interval_rules import (
    CLOSED_PRIOR_ACTION_ANCHORED_SUFFIX_CORRELATION_VERSION,
    STABLE_PHASE_HANDOFF_CORRELATION_VERSION,
    OwnershipIntervalRule,
)
from libs.alpaca_end_of_day_security_correlation.policy_rules import (
    CertifiedActiveSuffix,
    certified_active_suffix_ownership_rule,
)
from libs.alpaca_end_of_day_security_correlation.predecessor_prefix import (
    ACTIVE_SUCCESSOR_PREFIX_HANDOFF_CORRELATION_VERSION,
    SUCCESSOR_PREFIX_HANDOFF_CORRELATION_VERSION,
    SUCCESSOR_PREFIX_SPLIT_CHAIN_CORRELATION_VERSION,
)
from libs.alpaca_end_of_day_security_correlation.row_correlation import CorrelationCache
from libs.alpaca_end_of_day_security_correlation.same_ticker_distribution import (
    CORRELATION_VERSION as SAME_TICKER_DISTRIBUTION_VERSION,
)
from libs.alpaca_end_of_day_security_correlation.split_predecessor_candidate import (
    NAME as SPLIT_PREDECESSOR_RULE,
)
from libs.alpaca_end_of_day_security_correlation.split_rename_ownership import VERSION as SPLIT_RENAME_VERSION
from libs.alpaca_end_of_day_security_correlation.split_source_candidate import NAME as EXPLICIT_SPLIT_SOURCE_RULE
from libs.alpaca_end_of_day_security_correlation.stock_merger_occupation import (
    CORRELATION_VERSION as CROSS_LABEL_STOCK_MERGER_VERSION,
)
from libs.alpaca_end_of_day_security_correlation.stock_merger_occupation import (
    DEPARTURE_VERSION as STOCK_MERGER_DEPARTURE_VERSION,
)
from libs.alpaca_end_of_day_security_correlation.terminal_episode import (
    ACTION_ANCHORED_VACANT_TICKER_BRIDGE_CORRELATION_VERSION,
    VACANT_TICKER_BRIDGE_CORRELATION_VERSION,
)
from libs.alpaca_end_of_day_security_correlation.unit_origin_episode import NAME as UNIT_EPISODE_RULE
from libs.alpaca_lineage_build.occupancy import (
    may_have_action_anchored_current_suffix,
    reconcile_duplicate_foreign_occupancy,
)
from libs.alpaca_pricing_download.contract import ADJUSTMENTS, NEW_YORK, timestamp

from .contract import CorrelationPolicyError, LineageError, document_digest
from .policy_active_suffix import (
    FACT_TYPES as ACTIVE_SUFFIX_FACT_TYPES,
)
from .policy_active_suffix import (
    ActiveSuffixCertificate,
    ActiveSuffixRule,
    prepare_active_suffix_policy,
    validate_active_suffix_effect,
    with_active_suffix_rule,
)
from .policy_evidence_quality import (
    EFFECT as EVIDENCE_EFFECT,
)
from .policy_evidence_quality import (
    FACT_TYPES as EVIDENCE_FACT_TYPES,
)
from .policy_evidence_quality import (
    EvidenceQualityRule,
    _candidate_pairs,
    _facts_for_pair,
    _rate_equivalent,
    apply_evidence_quality_policy,
)
from .pricing import empty_exclusions, rule_loaders

PUBLISHED_PROFILE = "published_v59"
CORRECTED_PROFILE = "corrected_v59"
PUBLISHED_RECONCILIATION = "reconcile_duplicate_foreign_occupancy_v1"
CORRECTED_RECONCILIATION = "reconcile_duplicate_foreign_occupancy_v2"
PUBLISHED_SUFFIX = "action_anchored_current_ticker_occupancy_v1"
CORRECTED_SUFFIX = "action_anchored_current_ticker_occupancy_v2"
LEGACY_DEPENDENCY = "legacy_frozen_reconciliation_projection_may_enable_suffix"
INDEPENDENT_DEPENDENCY = "independent_raw_evidence_projection_unchanged"
FOURTH_RULE_NAME = "action_anchored_current_ticker_occupancy"

_NEGATIVE_SUFFIX_FACTS = frozenset(
    (
        "suffix.unresolved_relevant_occupancy_present",
        "suffix.competing_occupancy_on_or_after_anchor",
        "suffix.structural_candidate_link_present",
        "suffix.uuid_candidate_edge_present",
    )
)
_NEGATIVE_RECONCILIATION_FACTS = frozenset(
    (
        "quality.endpoint_lookup_unresolved",
        "quality.selected_structural_link_present",
    )
)


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _correlate_until_stable(
    store,
    inputs,
    evidence,
    cache,
    previous,
    *,
    policy,
    suffix_sources=frozenset(),
    occupancy_reconciliations=None,
    phase_trace=None,
    established_reports=None,
):
    """Run only the rule implementations selected by the compiled policy."""
    occupancy_reconciliations = occupancy_reconciliations or {}
    completed, dependencies = {}, {}
    for pass_number in range(1, policy.max_passes + 1):
        sessions, correlation, rows = rule_loaders(inputs, previous, cache)
        reports = {}
        for symbol, view in sorted(inputs.items()):
            accepted = getattr(view, "accepted_report", None)
            retained_split = getattr(view, "retained_split", None)
            if accepted is None and retained_split is not None and cache.split_suffix_current_sources:
                accepted = retained_split.assignments
            if accepted is not None and accepted["source_row_count"] == accepted["correlated"]["row_count"]:
                reports[symbol] = accepted
                dependencies[symbol] = {}
                continue
            if established_reports is not None and established_reports[symbol]["uncorrelated"]["row_count"] == 0:
                reports[symbol] = established_reports[symbol]
                dependencies[symbol] = {}
                continue
            if symbol in completed and all(
                previous.get(name) is value for name, value in dependencies[symbol].items()
            ):
                reports[symbol] = completed[symbol]
                continue
            observed = {}

            def selected_correlation(name):
                # Missing counterpart evidence is a completed dependency too.
                # Only a changed report actually consulted by this owner can
                # invalidate its result in a later fixed-point pass.
                observed[name] = previous.get(name)
                return correlation(name)

            report = build_security_correlation_report(
                {"symbol": symbol, "local": view.local, "lineage": evidence[symbol]},
                store,
                authenticated_download_reader=view.reader,
                verified_session_exclusions_reader=empty_exclusions,
                authenticated_symbol_sessions=sessions,
                correlation_loader=selected_correlation,
                source_rows_loader=rows,
                cache=cache,
                ownership_interval_rules=policy.ownership_rules,
                row_correlation_rules=policy.row_rules,
                occupancy_reconciliations=occupancy_reconciliations.get(symbol, ()),
                include_action_anchored_current_suffix=symbol in suffix_sources,
                established_report=established_reports[symbol] if established_reports is not None else accepted,
            )
            if getattr(policy, "implementation_correlation_version", 0) >= 94:
                # These are the dates already normalized by this group's row producer.
                view.membership_session_dates = cache._sessions
            prior = previous.get(symbol)
            reports[symbol] = prior if report == prior else report
            completed[symbol] = reports[symbol]
            dependencies[symbol] = observed
        stable = all(
            reports.get(name) is value for observed in dependencies.values() for name, value in observed.items()
        )
        if phase_trace is not None:
            phase_trace.append(
                {
                    "pass": pass_number,
                    "reports_sha256": document_digest(reports),
                    "stable": stable,
                }
            )
        if stable:
            return reports
        previous = reports
    raise LineageError("lineage correlation did not reach its policy fixed point")


def _register_sources(cache: CorrelationCache, inputs: dict[str, Any]) -> None:
    accepted = {}
    dated = {}
    for symbol, view in inputs.items():
        accepted[symbol] = getattr(view, "accepted_identity_memberships", None) or {}
        if periods := getattr(view, "accepted_dated_identity_memberships", None):
            dated[symbol] = periods
        graph = getattr(view, "accepted_uuid_lineage_candidates", None)
        if graph is not None:
            cache._uuid_candidates[id(graph[0])] = graph
        if getattr(view, "materialized", True) is False:
            continue
        distribution = getattr(view, "accepted_same_ticker_distribution", None)
        if distribution is not None:
            cache.accepted_same_ticker_distributions[symbol] = distribution
        cache.register_name_change_source(
            symbol,
            view.downloads.values(),
            complete=all(
                descriptor.get("rows", len(view.downloads[descriptor["file"]].rows))
                == len(view.downloads[descriptor["file"]].rows)
                for descriptor in view.local["downloads"]
            ),
        )
        retained_split = getattr(view, "retained_split", None)
        if retained_split is not None and cache.split_suffix_current_sources:
            accepted[symbol] = retained_split.memberships
            cache.accepted_current_source_ownership[symbol] = (retained_split.ownership, None)
            cache.retained_split_suffixes.add(symbol)
            continue
        certificate = getattr(view, "accepted_current_source_ownership", None)
        if certificate is not None:
            descriptor = next(item for item in view.local["downloads"] if item["adjustment"] == "raw")
            last = descriptor.get("to")
            cache.accepted_current_source_ownership[symbol] = (
                certificate,
                timestamp(last).astimezone(NEW_YORK).date().isoformat() if last else None,
            )
    cache.accepted_identity_memberships = accepted
    cache.accepted_dated_identity_memberships = dated


def _correlation_cache(policy, *, retained_symbol_observations=None) -> CorrelationCache:
    cache = CorrelationCache(
        sourced_rename_certificates=False,
        public_common_certificates=False,
        new_public_parent_continuations=False,
        closed_departure_current_sources=policy.implementation_correlation_version >= 80,
        retired_label_observations=policy.implementation_correlation_version >= 94,
        same_ticker_distributions=(
            policy.implementation_correlation_version >= SAME_TICKER_DISTRIBUTION_VERSION
        ),
        processing_date_successor_seams=(
            policy.implementation_correlation_version >= PROCESSING_DATE_SUCCESSOR_SEAM_CORRELATION_VERSION
        ),
        historical_successor_seams=policy.implementation_correlation_version
        >= HISTORICAL_SUCCESSOR_SEAM_VERSION,
        closed_successor_processing_date_bridges=(
            policy.implementation_correlation_version >= CLOSED_SUCCESSOR_PROCESSING_DATE_VERSION
        ),
        closed_terminal_departures=policy.implementation_correlation_version >= TERMINAL_DEPARTURE_VERSION,
        prior_claim_current_sources=policy.implementation_correlation_version >= PRIOR_CLAIM_VERSION,
        split_suffix_current_sources=policy.implementation_correlation_version >= SPLIT_SUFFIX_VERSION,
        split_continuity=policy.implementation_correlation_version >= SPLIT_CONTINUITY_VERSION,
        resumed_current_sources=policy.implementation_correlation_version >= RESUMED_CURRENT_SOURCE_VERSION,
        dated_current_anchor_sources=policy.implementation_correlation_version >= DATED_CURRENT_ANCHOR_VERSION,
        independent_split_peers=any(rule.name == EXPLICIT_SPLIT_SOURCE_RULE for rule in policy.row_rules),
        bounded_split_predecessors=any(rule.name == SPLIT_PREDECESSOR_RULE for rule in policy.row_rules),
        unit_origin_episodes=any(rule.name == UNIT_EPISODE_RULE for rule in policy.row_rules),
        resumed_departure_episodes=any(
            rule.name == "current_source_after_departure_and_inert_bridge" for rule in policy.row_rules
        ),
        rename_gap_prefixes=any(
            rule.name == "historical_same_issue_rename_before_reuse_gap" for rule in policy.row_rules
        ),
        retained_symbol_observations=retained_symbol_observations,
        observed_current_sessions=policy.implementation_correlation_version >= OBSERVED_CURRENT_SESSION_VERSION,
        cross_label_stock_merger_occupation=(
            policy.implementation_correlation_version >= CROSS_LABEL_STOCK_MERGER_VERSION
        ),
        stock_merger_departure=policy.implementation_correlation_version >= STOCK_MERGER_DEPARTURE_VERSION,
        former_ticker_occupation=policy.implementation_correlation_version >= FORMER_TICKER_VERSION,
        cash_due_bill_continuations=policy.implementation_correlation_version >= DUE_BILL_CASH_VERSION,
        main_component_arrivals=(
            policy.implementation_correlation_version >= MAIN_COMPONENT_ARRIVAL_CORRELATION_VERSION
        ),
        sourced_succession_certificates=False,
        completed_event_scope=(
            policy.implementation_correlation_version >= COMPLETED_EVENT_SCOPE_CORRELATION_VERSION
        ),
        complete_certificate_conflicts=(
            policy.implementation_correlation_version >= COMPLETE_CERTIFICATE_CONFLICT_CORRELATION_VERSION
        ),
        stable_phase_handoffs=(
            policy.implementation_correlation_version >= STABLE_PHASE_HANDOFF_CORRELATION_VERSION
        ),
        ownership_interval_rules=policy.ownership_rules,
        row_correlation_rules=policy.row_rules,
        exact_same_symbol_handoffs=(
            policy.implementation_correlation_version >= EXACT_SAME_SYMBOL_HANDOFF_CORRELATION_VERSION
        ),
        bounded_entry_same_symbol_handoffs=(
            policy.implementation_correlation_version >= BOUNDED_ENTRY_SAME_SYMBOL_HANDOFF_CORRELATION_VERSION
        ),
        partial_shared_uuid_suffixes=(
            policy.implementation_correlation_version >= PARTIAL_SHARED_UUID_SUFFIX_CORRELATION_VERSION
        ),
        single_session_shared_uuid_histories=(
            policy.implementation_correlation_version >= SINGLE_SESSION_SHARED_UUID_HISTORY_CORRELATION_VERSION
        ),
        early_successor_source_bridges=(
            policy.implementation_correlation_version >= EARLY_SUCCESSOR_SOURCE_BRIDGE_CORRELATION_VERSION
        ),
        terminal_carry_forward_exclusions=(
            policy.implementation_correlation_version >= TERMINAL_CARRY_FORWARD_EXCLUSION_CORRELATION_VERSION
        ),
        post_padding_shared_uuid_suffixes=(
            policy.implementation_correlation_version >= POST_PADDING_SHARED_UUID_SUFFIX_CORRELATION_VERSION
        ),
        split_adjusted_post_padding_aliases=(
            policy.implementation_correlation_version >= SPLIT_ADJUSTED_POST_PADDING_ALIAS_CORRELATION_VERSION
        ),
        vacant_ticker_bridge_exclusions=(
            policy.implementation_correlation_version >= VACANT_TICKER_BRIDGE_CORRELATION_VERSION
        ),
        action_anchored_vacant_ticker_bridges=(
            policy.implementation_correlation_version >= ACTION_ANCHORED_VACANT_TICKER_BRIDGE_CORRELATION_VERSION
        ),
        pre_entry_carry_forward_exclusions=(
            policy.implementation_correlation_version >= PRE_ENTRY_AND_COMPONENT_HANDOFF_CORRELATION_VERSION
        ),
        component_anchored_early_successors=(
            policy.implementation_correlation_version >= PRE_ENTRY_AND_COMPONENT_HANDOFF_CORRELATION_VERSION
        ),
        extended_component_handoffs=(
            policy.implementation_correlation_version >= EXTENDED_COMPONENT_HANDOFF_CORRELATION_VERSION
        ),
        internal_component_handoffs=(
            policy.implementation_correlation_version >= INTERNAL_COMPONENT_HANDOFF_CORRELATION_VERSION
        ),
        mapped_successor_prefixes=(
            policy.implementation_correlation_version >= SUCCESSOR_PREFIX_HANDOFF_CORRELATION_VERSION
        ),
        mapped_successor_split_chains=(
            policy.implementation_correlation_version >= SUCCESSOR_PREFIX_SPLIT_CHAIN_CORRELATION_VERSION
        ),
        split_adjusted_rename_prefixes=(
            policy.implementation_correlation_version >= SPLIT_ADJUSTED_RENAME_PREFIX_VERSION
        ),
        bounded_rename_prefixes=policy.implementation_correlation_version >= BOUNDED_RENAME_PREFIX_VERSION,
        bound_split_renames=policy.implementation_correlation_version >= SPLIT_RENAME_VERSION,
        active_successor_prefixes=(
            policy.implementation_correlation_version >= ACTIVE_SUCCESSOR_PREFIX_HANDOFF_CORRELATION_VERSION
        ),
        closed_prior_action_anchored_suffixes=(
            policy.implementation_correlation_version >= CLOSED_PRIOR_ACTION_ANCHORED_SUFFIX_CORRELATION_VERSION
        ),
    )

    cache.emit_empty_rename_membership = policy.implementation_correlation_version >= 81
    return cache


def _selected_group_cache(
    store,
    policy,
    inputs,
    evidence,
    *,
    selected_group,
    unavailable_pricing,
    auxiliary_evidence=None,
    closed_sources=None,
    closed_evidence=None,
    retained_symbol_observations=None,
):
    """Keep completed producers when a peer interrupts this immutable group.

    PricingInput and metadata objects live for one selected operation. Retaining
    their references prevents identity reuse; changed policy, source generation,
    store, selected scope, inputs or metadata select a fresh cache. Nothing
    probes storage. Unbound legacy adapters receive an invocation-local cache.
    """

    def new_cache():
        cache = _correlation_cache(policy, retained_symbol_observations=retained_symbol_observations)
        cache.selected_evidence = {**evidence, **(auxiliary_evidence or {})}
        auxiliary = set(auxiliary_evidence or {})
        cache.rename_scope_complete = (
            auxiliary == set(unavailable_pricing)
            and not auxiliary.intersection(inputs)
            and set(selected_group) == inputs.keys() | auxiliary
        )
        fresh_scope = (
            (cache.former_ticker_occupation or cache.cash_due_bill_continuations)
            and not closed_sources
            and cache.rename_scope_complete
            and complete_source_scope(inputs, minimum_sources=1 if cache.cash_due_bill_continuations else 2)
        )
        cache.former_ticker_occupation &= fresh_scope and len(inputs) >= 2
        cache.cash_due_bill_continuations &= fresh_scope
        if cache.former_ticker_occupation:
            cache.former_source_generations = {name: view.source_sha256 for name, view in inputs.items()}
        cache.closed_departure_current_sources &= set(selected_group) == set(inputs) and not unavailable_pricing
        return cache

    if (
        not inputs
        or policy.implementation_correlation_version < 80
        or any(
            not isinstance(getattr(view, "source_sha256", None), str) or not view.source_sha256
            for view in inputs.values()
        )
    ):
        return new_cache()
    owner = inputs[min(inputs)]
    binding = (
        abspath(store),
        tuple(sorted(selected_group)),
        tuple(sorted(unavailable_pricing)),
        tuple((name, view.source_sha256, id(view), id(evidence[name])) for name, view in sorted(inputs.items())),
        tuple((name, id(item)) for name, item in sorted((auxiliary_evidence or {}).items())),
        tuple((name, id(item)) for name, item in sorted((retained_symbol_observations or {}).items())),
        tuple(
            (name, view.source_sha256, id(view.previous), id((closed_evidence or {})[name]))
            for name, view in sorted((closed_sources or {}).items())
        ),
    )
    held = getattr(owner, "_completed_correlation_producers", None)
    if held is not None and held[0] is policy and held[1] == binding:
        return held[3]
    cache = new_cache()
    owner._completed_correlation_producers = (
        policy,
        binding,
        (
            tuple(view for view in inputs.values() if view is not owner),
            tuple(evidence.values()),
            tuple((closed_evidence or {}).values()),
            tuple((closed_sources or {}).values()),
            tuple((retained_symbol_observations or {}).values()),
        ),
        cache,
    )
    return cache


def _unchanged_evidence_report(
    evidence: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    digests = {symbol: _digest(document) for symbol, document in sorted(evidence.items())}
    return {
        "fact_producers": [],
        "rules": [],
        "raw_evidence_sha256": digests,
        "candidate_evidence_sha256": dict(digests),
        "quarantine_count": 0,
        "quarantines": [],
        "trace_truncated": False,
    }


def _action_by_id(document: dict[str, Any], action_id: Any) -> dict[str, Any] | None:
    if not isinstance(action_id, str) or not action_id:
        return None
    matches = [
        item
        for item in document.get("corporate_actions", ())
        if isinstance(item, dict) and item.get("id") == action_id
    ]
    return matches[0] if len(matches) == 1 else None


def _corrected_reconciliation_rule() -> EvidenceQualityRule:
    return EvidenceQualityRule(
        rule_id="RECONCILE_PROVED_DUPLICATE_FOREIGN_OCCUPANCY",
        description="Reconcile only an exact, complete and structurally unexplained own-label duplicate.",
        scope="cross_receipt_action_pair",
        conditions=tuple((name, name not in _NEGATIVE_RECONCILIATION_FACTS) for name in EVIDENCE_FACT_TYPES),
        effect=tuple(EVIDENCE_EFFECT.items()),
    )


def _corrected_reconciliations(
    inputs: dict[str, Any],
    evidence: dict[str, dict[str, Any]],
    baseline: dict[str, dict[str, Any]],
    evidence_generations: dict[str, str],
    local_reports: dict[str, dict[str, Any]],
    quality_rule: EvidenceQualityRule | None = None,
) -> tuple[
    dict[str, tuple[dict[str, Any], ...]],
    list[dict[str, Any]],
    dict[str, Any],
]:
    """Retain published v59 gates and additionally require bounded rate equality."""
    published = reconcile_duplicate_foreign_occupancy(inputs, evidence, baseline)
    quality_rule = _corrected_reconciliation_rule() if quality_rule is None else quality_rule
    _, quality_report = apply_evidence_quality_policy(
        evidence,
        (quality_rule,),
        evidence_generations=evidence_generations,
        local_reports=local_reports,
    )
    proved = set()
    for pair in _candidate_pairs(evidence):
        facts, _ = _facts_for_pair(pair, evidence, evidence_generations, local_reports)
        if quality_rule.matches(facts):
            proved.add(
                (
                    pair.subject.receipt_symbol,
                    pair.subject.action["id"],
                    pair.reference.receipt_symbol,
                    pair.reference.action["id"],
                )
            )
    accepted: dict[str, list[dict[str, Any]]] = {}
    evaluations = []
    for symbol, decisions in sorted(published.items()):
        for decision in decisions:
            owner = decision.get("authoritative_symbol")
            subject_action = _action_by_id(evidence[symbol], decision.get("action_id"))
            owner_document = evidence.get(owner) if isinstance(owner, str) else None
            owner_action = (
                _action_by_id(owner_document, decision.get("authoritative_action_id"))
                if isinstance(owner_document, dict)
                else None
            )
            equivalent = (
                _rate_equivalent(subject_action.get("rate"), owner_action.get("rate"))
                if subject_action is not None and owner_action is not None
                else None
            )
            full_quality_match = (
                symbol,
                decision.get("action_id"),
                owner,
                decision.get("authoritative_action_id"),
            ) in proved
            expected_rate_equivalence = dict(quality_rule.conditions)["quality.rate_precision_equivalent"]
            rate_gate_matches = equivalent is expected_rate_equivalence
            evaluations.append(
                {
                    "subject_symbol": symbol,
                    "subject_evidence_sha256": evidence_generations.get(symbol),
                    "subject_action_id": decision.get("action_id"),
                    "authoritative_symbol": owner,
                    "authoritative_evidence_sha256": evidence_generations.get(owner),
                    "authoritative_action_id": decision.get("authoritative_action_id"),
                    "rate_precision_equivalent": equivalent,
                    "full_quality_match": full_quality_match,
                    "accepted": rate_gate_matches and full_quality_match,
                }
            )
            if rate_gate_matches and full_quality_match:
                accepted.setdefault(symbol, []).append(decision)
    return (
        {
            symbol: tuple(sorted(values, key=lambda item: (item["effective_date"], item["action_id"])))
            for symbol, values in accepted.items()
        },
        evaluations,
        quality_report,
    )


def _corrected_suffix_rule() -> ActiveSuffixRule:
    return ActiveSuffixRule(
        rule_id="ASSIGN_BOUNDED_ACTIVE_UUID_SUFFIX",
        description=(
            "Assign only the generation-bound observed suffix proved by complete, uncontested occupancy."
        ),
        scope="single_symbol_observed_suffix",
        conditions=tuple((name, name not in _NEGATIVE_SUFFIX_FACTS) for name in ACTIVE_SUFFIX_FACT_TYPES),
        effect=(
            ("type", "assign_observed_suffix"),
            ("identity", "exact_active_asset"),
            ("start", "positive_evidence_anchor"),
            ("membership", "single_asset"),
        ),
    )


def _certificate_ownership_rule(
    certificates: tuple[ActiveSuffixCertificate, ...],
) -> OwnershipIntervalRule:
    if len({item.symbol for item in certificates}) != len(certificates):
        raise CorrelationPolicyError("corrected suffix certificates contain duplicate symbols")
    return certified_active_suffix_ownership_rule(
        tuple(
            CertifiedActiveSuffix(
                symbol=item.symbol,
                asset_id=item.asset_id,
                cusip=item.cusip,
                start_date_inclusive=item.anchor_date,
                end_date_exclusive=item.end_exclusive,
                supporting_action_ids=item.anchor_action_ids,
                session_dates=item.suffix_sessions,
            )
            for item in certificates
        ),
        rule_name=FOURTH_RULE_NAME,
    )


def _applied_fourth_rule_intervals(reports: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    applied = []
    for symbol, report in sorted(reports.items()):
        for interval in report.get("ticker_ownership_intervals", ()):
            rules = interval.get("ownership_interval_rules") if isinstance(interval, dict) else None
            if not isinstance(rules, list) or not any(
                isinstance(rule, dict) and rule.get("name") == FOURTH_RULE_NAME for rule in rules
            ):
                continue
            applied.append({"symbol": symbol, **interval})
    return applied


_POSITION_FIELDS = frozenset(
    (
        "adjustment",
        "row_start",
        "row_end",
        "row_count",
        "first_timestamp",
        "last_timestamp",
        "from",
        "to",
    )
)


def _report_rows(report: dict[str, Any]) -> dict[tuple[str, int], tuple[str, dict[str, Any]]]:
    rows = {}
    for branch in ("correlated", "uncorrelated"):
        for segment in report[branch]["segments"]:
            value = {key: item for key, item in segment.items() if key not in _POSITION_FIELDS}
            adjustment = segment["adjustment"]
            for index in range(segment["row_start"], segment["row_end"] + 1):
                key = (adjustment, index)
                if key in rows:
                    raise CorrelationPolicyError("correlation phase output contains overlapping rows")
                rows[key] = (branch, value)
    if len(rows) != report["source_row_count"]:
        raise CorrelationPolicyError("correlation phase output does not exhaust source rows")
    return rows


def _validate_phase_monotonicity(
    baseline: dict[str, dict[str, Any]],
    final: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    def semantics(value):
        return value

    if set(baseline) != set(final):
        raise CorrelationPolicyError("second fixed point changed the selected source set")
    completed = []
    preserved_correlated = 0
    newly_resolved = 0
    for symbol in sorted(baseline):
        before = baseline[symbol]
        after = final[symbol]
        if before["uncorrelated"]["row_count"] == 0:
            if before != after:
                raise CorrelationPolicyError("second fixed point changed a completed baseline report")
            completed.append(symbol)
            continue
        before_rows = _report_rows(before)
        after_rows = _report_rows(after)
        if set(before_rows) != set(after_rows):
            raise CorrelationPolicyError("second fixed point changed the baseline row set")
        for key, before_value in before_rows.items():
            after_value = after_rows[key]
            if before_value[0] == "correlated":
                if semantics(after_value) != semantics(before_value):
                    raise CorrelationPolicyError("second fixed point changed an established correlated row")
                preserved_correlated += 1
            elif after_value[0] == "uncorrelated":
                # A second pass may add incidental diagnostics to a row that
                # remains unresolved. It still cannot turn that row into any
                # branch other than unresolved or a proved correlation.
                continue
            elif after_value[0] == "correlated":
                newly_resolved += 1
            else:
                raise CorrelationPolicyError("second fixed point produced an unknown row branch")
    return {
        "completed_sources_unchanged": completed,
        "preserved_correlated_row_count": preserved_correlated,
        "newly_resolved_row_count": newly_resolved,
        "only_baseline_unresolved_rows_resolved": True,
    }


def _validate_corrected_certificate_effect(
    baseline: dict[str, dict[str, Any]],
    reports: dict[str, dict[str, Any]],
    inputs: dict[str, Any],
    certificates: tuple[ActiveSuffixCertificate, ...],
) -> None:
    for certificate in certificates:
        report = reports[certificate.symbol]
        expected = {item.isoformat() for item in certificate.suffix_sessions}
        assigned = {adjustment: set() for adjustment in ADJUSTMENTS}
        before_rows = _report_rows(baseline[certificate.symbol])
        after_rows = _report_rows(report)
        for (adjustment, row_number), after_value in sorted(after_rows.items()):
            before_value = before_rows[(adjustment, row_number)]
            if before_value[0] == "correlated" or after_value[0] != "correlated":
                continue
            if adjustment not in assigned:
                raise CorrelationPolicyError("corrected ownership fallback produced an unknown adjustment")
            rows = inputs[certificate.symbol].views[adjustment]
            session_date = timestamp(rows[row_number - 1][0]).astimezone(NEW_YORK).date()
            if (
                session_date < certificate.anchor_date
                or session_date >= certificate.end_exclusive
                or session_date.isoformat() not in expected
            ):
                raise CorrelationPolicyError(
                    "corrected ownership fallback exceeded its exact certified session set"
                )
            value = after_value[1]
            asset_id = (value.get("canonical_security") or {}).get("alpaca_asset_id")
            identity = value.get("security_identity")
            if asset_id != certificate.asset_id:
                raise CorrelationPolicyError("corrected ownership fallback assigned another asset")
            if (
                not isinstance(identity, dict)
                or identity.get("member_alpaca_asset_ids") != [certificate.asset_id]
                or identity.get("basis") != "single_alpaca_asset_id"
            ):
                raise CorrelationPolicyError(
                    "corrected ownership fallback exceeded its single-asset certificate"
                )
            assigned[adjustment].add(session_date.isoformat())
        if any(sessions != expected for sessions in assigned.values()):
            raise CorrelationPolicyError("corrected ownership fallback exceeded its exact certified session set")
        matching_intervals = [
            item
            for item in _applied_fourth_rule_intervals({certificate.symbol: report})
            if item.get("historical_symbol") == certificate.symbol
            and item.get("start_date_inclusive") == certificate.anchor_date.isoformat()
            and item.get("end_date_exclusive") == certificate.end_exclusive.isoformat()
        ]
        if len(matching_intervals) != 1:
            raise CorrelationPolicyError("corrected ownership fallback did not preserve its certified interval")


def correlate_schema_four(
    store,
    inputs: dict[str, Any],
    evidence: dict[str, dict[str, Any]],
    policy,
    *,
    selected_group: list[str],
    unavailable_pricing: list[str],
    evidence_generations: dict[str, str],
    pricing_generations: dict[str, str],
    include_trace: bool = True,
    auxiliary_evidence=None,
    closed_sources=None,
    closed_evidence=None,
    closed_report_loader=None,
    retained_symbol_observations=None,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """Execute the schema-v4 frozen-baseline/two-phase contract in memory."""
    cache = _selected_group_cache(
        store,
        policy,
        inputs,
        evidence,
        selected_group=selected_group,
        unavailable_pricing=unavailable_pricing,
        auxiliary_evidence=auxiliary_evidence,
        closed_sources=closed_sources,
        closed_evidence=closed_evidence,
        retained_symbol_observations=retained_symbol_observations,
    )
    cache.closed_sources = closed_sources or {}
    cache.closed_report_loader = closed_report_loader
    cache.selected_evidence.update(closed_evidence or {})
    if closed_sources:
        cache.rename_scope_complete = set(selected_group) == inputs.keys() | closed_sources.keys() | set(
            unavailable_pricing
        )
        cache.closed_departure_current_sources = False
    _register_sources(cache, inputs)
    phase_one_passes = [] if include_trace else None
    baseline = _correlate_until_stable(
        store,
        inputs,
        evidence,
        cache,
        {},
        policy=policy,
        phase_trace=phase_one_passes,
    )
    unresolved = {symbol for symbol, report in baseline.items() if report["uncorrelated"]["row_count"] > 0}
    raw_suffix_sources = frozenset(
        symbol
        for symbol in unresolved
        if (
            any(
                rule.name == FOURTH_RULE_NAME
                for interval in cache.lineage_analysis(
                    evidence[symbol], include_action_anchored_current_suffix=True
                )[0]
                for rule in interval.applied_rules
            )
            if cache.stable_phase_handoffs
            else may_have_action_anchored_current_suffix(
                evidence[symbol],
                allow_closed_prior=(
                    policy.implementation_correlation_version
                    >= CLOSED_PRIOR_ACTION_ANCHORED_SUFFIX_CORRELATION_VERSION
                ),
            )
        )
    )
    rate_evaluations: list[dict[str, Any]] = []
    quality_report = _unchanged_evidence_report(evidence) if include_trace else {}
    certificates: tuple[ActiveSuffixCertificate, ...] = ()
    certificate_trace: dict[str, Any] = {
        "fact_producers": [],
        "rules": [],
        "certificate_count": 0,
        "certificates": [],
        "certificate_sha256": None,
        "evaluations": [],
        "trace_truncated": False,
    }
    runtime_policy = policy

    if policy.fallback_profile == PUBLISHED_PROFILE:
        reconciliations = reconcile_duplicate_foreign_occupancy(inputs, evidence, baseline)
        suffix_sources = raw_suffix_sources | reconciliations.keys()
        legacy_enabled = sorted(set(reconciliations) - set(raw_suffix_sources))
    elif policy.fallback_profile == CORRECTED_PROFILE:
        reconciliations, rate_evaluations, quality_report = _corrected_reconciliations(
            inputs,
            evidence,
            baseline,
            evidence_generations,
            {symbol: getattr(view, "local", {}) for symbol, view in inputs.items()},
            policy.evidence_rules[0],
        )
        certificates, certificate_trace = prepare_active_suffix_policy(
            evidence,
            inputs,
            baseline,
            policy.active_suffix_rules,
            selected_group=selected_group,
            unavailable_pricing=unavailable_pricing,
            evidence_generations=evidence_generations,
            pricing_generations=pricing_generations,
            evidence_quality=quality_report,
        )
        suffix_sources = frozenset(item.symbol for item in certificates)
        legacy_enabled = []
        if certificates:
            corrected_fourth = _certificate_ownership_rule(certificates)
            runtime_policy = replace(
                policy,
                ownership_rules=(*policy.established_ownership_rules, corrected_fourth),
            )
            established_cache = cache
            cache = _correlation_cache(runtime_policy)
            if cache.stable_phase_handoffs:
                cache.inherit_continuity(established_cache)
            _register_sources(cache, inputs)
    else:
        raise CorrelationPolicyError(f"unknown schema-v4 fallback profile {policy.fallback_profile!r}")

    phase_two_passes = [] if include_trace else None
    if not reconciliations and not suffix_sources:
        reports = baseline
    else:
        reports = _correlate_until_stable(
            store,
            inputs,
            evidence,
            cache,
            baseline,
            suffix_sources=frozenset(suffix_sources),
            occupancy_reconciliations=reconciliations,
            policy=runtime_policy,
            phase_trace=phase_two_passes,
            established_reports=(
                baseline
                if policy.implementation_correlation_version >= STABLE_PHASE_HANDOFF_CORRELATION_VERSION
                else None
            ),
        )
    phase_invariants = _validate_phase_monotonicity(baseline, reports)
    if policy.fallback_profile == CORRECTED_PROFILE and certificates:
        _validate_corrected_certificate_effect(baseline, reports, inputs, certificates)

    if not include_trace:
        return reports, {}

    reconciliation_items = [
        {"symbol": symbol, **decision}
        for symbol, decisions in sorted(reconciliations.items())
        for decision in decisions
    ]
    baseline_completed = {
        symbol: report for symbol, report in sorted(baseline.items()) if report["uncorrelated"]["row_count"] == 0
    }
    baseline_correlated = {
        f"{symbol}:{adjustment}:{index}": value
        for symbol, report in sorted(baseline.items())
        for (adjustment, index), value in sorted(_report_rows(report).items())
        if value[0] == "correlated"
    }
    plan_object = {
        "phase_one_sha256": _digest(baseline),
        "reconciliations": reconciliation_items,
        "suffix_sources": sorted(suffix_sources),
        "certificates": certificate_trace["certificates"],
        "producer_dependency": policy.producer_dependency,
    }
    trace = {
        "profile": policy.fallback_profile,
        "baseline_frozen": True,
        "baseline_sha256": _digest(baseline),
        "phase_one": {
            "pass_count": len(phase_one_passes),
            "passes": phase_one_passes,
            "result_sha256": _digest(baseline),
            "row_counts": {
                symbol: {
                    "total": report["source_row_count"],
                    "correlated": report["correlated"]["row_count"],
                    "unresolved": report["uncorrelated"]["row_count"],
                }
                for symbol, report in sorted(baseline.items())
            },
            "protected_completed_sources_sha256": _digest(baseline_completed),
            "protected_correlated_rows_sha256": _digest(baseline_correlated),
        },
        "producer_evaluation": "once_from_frozen_baseline",
        "producer_dependency": policy.producer_dependency,
        "frozen_plan_sha256": _digest(plan_object),
        "reconciliation": {
            "producer": policy.reconciliation_producer,
            "decision_count": len(reconciliation_items),
            "decisions": reconciliation_items,
            "rate_evaluations": rate_evaluations,
            "quality_trace": quality_report,
        },
        "ownership_fallback": {
            "producer": policy.ownership_fallback_producer,
            "raw_candidate_sources": sorted(raw_suffix_sources),
            "selected_sources": sorted(suffix_sources),
            "enabled_rule_by_source": {symbol: FOURTH_RULE_NAME for symbol in sorted(suffix_sources)},
            "legacy_reconciliation_enabled_sources": legacy_enabled,
            "certificates": certificate_trace,
            "applied_intervals": _applied_fourth_rule_intervals(reports),
        },
        "second_fixed_point_executed": bool(reconciliations or suffix_sources),
        "phase_two": {
            "seed_sha256": _digest(baseline),
            "pass_count": len(phase_two_passes),
            "passes": phase_two_passes,
            "result_sha256": _digest(reports),
        },
        "phase_invariants": phase_invariants,
    }
    return reports, trace


def evaluate_policy(
    store,
    inputs: dict[str, Any],
    evidence: dict[str, dict[str, Any]],
    *,
    policy,
    selected_group: list[str] | None = None,
    unavailable_pricing: list[str] | None = None,
    evidence_generations: dict[str, str] | None = None,
    pricing_generations: dict[str, str] | None = None,
    execution_trace: dict[str, Any] | None = None,
    evidence_projection: dict[str, dict[str, Any]] | None = None,
    auxiliary_evidence=None,
    closed_sources=None,
    closed_evidence=None,
    closed_report_loader=None,
    retained_symbol_observations=None,
) -> dict[str, dict[str, Any]]:
    """Execute one compiled policy; there is no implicit Python-rule fallback."""
    from libs.alpaca_security_lineage.inference_evidence import accept_provider_evidence

    # Keep the acceptance on the selected owner so a retry preserves the actual
    # evidence objects and the group producer cache, rather than reaccepting copies.
    owner = inputs[min(inputs)] if inputs else None
    held = getattr(owner, "_provider_input_acceptances", None) if owner is not None else None
    if held is None:
        held = {}
        if owner is not None:
            owner._provider_input_acceptances = held

    def accept_selected(selected):
        result = {}
        for name, value in selected.items():
            key = id(value)
            if key not in held:
                held[key] = (value, accept_provider_evidence(value, where="fresh policy evidence"))
            result[name] = held[key][1]
        return result

    evidence = accept_selected(evidence)
    if evidence_projection is not None:
        evidence_projection = accept_selected(evidence_projection)
    if auxiliary_evidence is not None:
        auxiliary_evidence = accept_selected(auxiliary_evidence)
    # Mandatory phase/certificate checks establish this NEW decision at its owner.
    # They are not a reader-side audit of completed decisions. Detailed traces and
    # trace digests are opt-in; DO NOT add them to ordinary reuse for reassurance.
    if policy is None or not callable(getattr(policy, "provenance", None)):
        raise CorrelationPolicyError("correlation requires an explicit compiled policy")
    if set(inputs) != set(evidence):
        raise CorrelationPolicyError("correlation policy inputs and evidence must cover the same sources")

    if policy.schema_version < 4:
        candidate_evidence, evidence_quality = apply_evidence_quality_policy(
            evidence,
            policy.evidence_rules,
            evidence_generations=evidence_generations or {},
            local_reports={symbol: getattr(view, "local", {}) for symbol, view in inputs.items()},
        )
        cache = _correlation_cache(policy)
        _register_sources(cache, inputs)
        phase = [] if execution_trace is not None else None
        reports = _correlate_until_stable(
            store,
            inputs,
            candidate_evidence,
            cache,
            {},
            policy=policy,
            phase_trace=phase,
        )
        certificates, active_suffix = prepare_active_suffix_policy(
            candidate_evidence,
            inputs,
            reports,
            policy.active_suffix_rules,
            selected_group=selected_group or sorted(inputs),
            unavailable_pricing=unavailable_pricing or [],
            evidence_generations=evidence_generations or {},
            pricing_generations=pricing_generations or {},
            evidence_quality=evidence_quality,
        )
        if certificates:
            candidate_policy = replace(
                policy,
                row_rules=with_active_suffix_rule(policy.row_rules, certificates),
            )
            cache = _correlation_cache(candidate_policy)
            _register_sources(cache, inputs)
            reports = _correlate_until_stable(
                store,
                inputs,
                candidate_evidence,
                cache,
                {},
                policy=candidate_policy,
            )
            validate_active_suffix_effect(reports, certificates)
        trace = (
            {
                "profile": policy.execution_profile,
                "single_fixed_point": True,
                "evidence_quality": evidence_quality,
                "active_suffix": active_suffix,
                "phase_one": {
                    "pass_count": len(phase),
                    "passes": phase,
                    "result_sha256": _digest(reports),
                },
            }
            if execution_trace is not None
            else {}
        )
        projected = candidate_evidence
    else:
        reports, trace = correlate_schema_four(
            store,
            inputs,
            evidence,
            policy,
            selected_group=selected_group or sorted(inputs),
            unavailable_pricing=unavailable_pricing or [],
            evidence_generations=evidence_generations or {},
            pricing_generations=pricing_generations or {},
            include_trace=execution_trace is not None,
            auxiliary_evidence=auxiliary_evidence,
            closed_sources=closed_sources,
            closed_evidence=closed_evidence,
            closed_report_loader=closed_report_loader,
            retained_symbol_observations=retained_symbol_observations,
        )
        projected = evidence

    provenance = policy.provenance()
    reports = {
        symbol: {**report, "correlation_policy": provenance} for symbol, report in sorted(reports.items())
    }
    if execution_trace is not None:
        execution_trace.clear()
        execution_trace.update(trace)
    if evidence_projection is not None:
        evidence_projection.clear()
        evidence_projection.update(projected)
    return reports

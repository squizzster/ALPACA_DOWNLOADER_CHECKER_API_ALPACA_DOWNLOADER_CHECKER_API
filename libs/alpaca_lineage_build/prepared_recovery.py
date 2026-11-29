"""Install reviewed, generation-bound producer outputs without recomputing them.

The completed candidate owns correlation, numerical choice and assignment
construction. Ingress accepts its envelope once. Locked selector checks establish
applicability; they never authorize another comparison or historical payload read.
The ordinary publication journal owns installation and interruption recovery.
"""

from copy import deepcopy
from dataclasses import dataclass, replace
from pathlib import Path

from libs.alpaca_security_lineage.inference_evidence import reject_assertions

from . import storage
from .assignment_handoff import accept_observation_choices, selected
from .continuation import validate_handoff
from .contract import COMPUTATION_REVISION, LineageError, document_digest
from .correlation_policy_contract import valid_sha256
from .retained_recovery import RECOVERY_BOUNDARY, RecoverySelection, accept_selection

CANDIDATE_BOUNDARY = "alpaca_retained_candidate_handoff"
CANDIDATE_VERSION = 1


@dataclass(frozen=True)
class PreparedCandidate:
    receipts: dict
    boundaries: dict
    previous: dict
    policy: dict
    assignments: dict
    observations: object = None
    execution_sha256: str | None = None
    unchanged_sources: tuple = ()


_ASSERTED_OUTPUTS = (
    "documented_identity_membership",
    "sourced_rename_membership",
    "sourced_rename_ownership",
    "public_common_continuation_membership",
    "public_common_continuation_ownership",
    "security_relations",
)
_RESEARCH_EDGE_TYPES = frozenset(
    {"holding_company_succession", "public_common_continuation", "sourced_ticker_change"}
)


def _researched_output(field, value):
    if not value:
        return False
    if isinstance(value, dict):
        if field in {"sourced_rename_membership", "public_common_continuation_membership"}:
            return bool(value.get("certificates"))
        if field == "security_relations":
            return bool(value.get("relations"))
    return True


def _researched_edge(edge):
    return isinstance(edge, dict) and (
        bool(edge.get("sourced_fact_id") or edge.get("source_fact_id"))
        or edge.get("edge_type") in _RESEARCH_EDGE_TYPES
    )


def require_assertion_free_outputs(receipts, previous, policy):
    """Reject newly supplied facts while leaving baseline closed decisions alone.

    This boundary accepts new candidate output, never a frozen publication
    journal. Existing accepted receipts are independently selected baseline values
    and are not interpreted as new assertions or revalidated here.
    """
    try:
        reject_assertions(policy, where="prepared candidate policy")
        for name, receipt in receipts.items():
            reject_assertions(receipt.get("evidence", {}), where=name + ": prepared candidate evidence")
            reject_assertions(receipt.get("correlation_policy", {}), where=name + ": candidate policy")
            origin = receipt.get("research_admission") or {}
            scope = origin.get("approved_scope", {})
            if scope.get("canonical_applications"):
                raise ValueError("prepared candidate cannot admit researched factual applications")
            old = previous.get(name, {})
            for field in _ASSERTED_OUTPUTS:
                if _researched_output(field, receipt.get(field)) and receipt.get(field) != old.get(field):
                    raise ValueError("prepared candidate cannot introduce researched ownership: " + field)
            prior_edges = old.get("uuid_lineage_edges", ())
            for edge in receipt.get("uuid_lineage_edges", ()):
                if _researched_edge(edge) and edge not in prior_edges:
                    raise ValueError("prepared candidate cannot introduce a researched UUID edge")
    except (ValueError, AttributeError, TypeError) as error:
        raise LineageError(str(error)) from error


def accept_candidate(value, store, *, selection=None):
    """Accept saved output and its completed review, without replaying the lab."""
    policy = value.get("policy")
    review = value.get("review")
    if (
        type(value.get("version")) is not int
        or value["version"] != CANDIDATE_VERSION
        or value.get("boundary") != CANDIDATE_BOUNDARY
        or value.get("computation_revision") != COMPUTATION_REVISION
        or not isinstance(policy, dict)
        or policy.get("policy_role") != "production"
        or not isinstance(review, dict)
        or review.get("version") != 1
        or review.get("status") != "approved"
        or not isinstance(review.get("conclusion"), str)
        or not review["conclusion"]
    ):
        raise LineageError("prepared candidate requires a complete approved review and production policy")
    scope = {
        "schema_version": 1,
        "boundary": RECOVERY_BOUNDARY,
        "store": value.get("store"),
        "correlation_policy_sha256": policy.get("semantic_sha256"),
        "groups": [
            {
                "members": value.get("members"),
                "pricing_generations": value.get("pricing_generations"),
                "receipt_generations": value.get("receipt_generations"),
            }
        ],
    }
    if selection is None:
        selection = accept_selection(scope, store)
    elif (
        not isinstance(selection, RecoverySelection)
        or selection.store != Path(store).absolute()
        or str(selection.store) != value.get("store")
        or selection.policy_sha256 != policy.get("semantic_sha256")
        or len(selection.groups) != 1
        or (
            list(selection.groups[0].members) != value.get("members")
            or selection.groups[0].pricing != value.get("pricing_generations")
            or selection.groups[0].receipts != value.get("receipt_generations")
        )
    ):
        raise LineageError("accepted recovery selection does not match prepared output")
    group = selection.groups[0]
    preparation = value.get("preparation")
    execution = None
    if preparation is not None:
        if (
            not isinstance(preparation, dict)
            or preparation.get("operation_id") != group.operation_id
            or not valid_sha256(preparation.get("execution_sha256"))
            or type(preparation.get("market_evidence")) is not bool
        ):
            raise LineageError("invalid canonical candidate preparation scope")
        execution = preparation["execution_sha256"]
        marker = preparation
        if "output_generation" in value:
            if not valid_sha256(value["output_generation"]):
                raise LineageError("invalid canonical candidate output generation")
            marker = {"preparation": preparation, "output_generation": value["output_generation"]}
        group = replace(group, operation_id=document_digest(marker))
        selection = replace(selection, groups=(group,))
    receipts, boundaries, previous = (
        value.get("candidate_receipts"),
        value.get("candidate_boundaries"),
        value.get("baseline_receipts"),
    )
    unchanged = value.get("unchanged_sources", {})
    if (
        not isinstance(unchanged, dict)
        or not unchanged.keys() <= group.receipts.keys()
        or any(generation != group.receipts[name] for name, generation in unchanged.items())
    ):
        raise LineageError("borrowed peer does not match its selected receipt generation")
    changed = group.receipts.keys() - unchanged.keys()
    if (
        not changed
        or not isinstance(previous, dict)
        or previous.keys() != group.receipts.keys()
        or any(not isinstance(items, dict) or items.keys() != changed for items in (receipts, boundaries))
    ):
        raise LineageError("prepared candidate output does not cover its selected sources")
    require_assertion_free_outputs(receipts, previous, policy)
    receipts = {**receipts, **{name: previous[name] for name in unchanged}}
    boundaries = {**boundaries, **{name: {} for name in unchanged}}
    assignments = {name: receipt["boundaries"] for name, receipt in receipts.items()}
    if any(
        receipt.get("dated_label_completion") is not None
        and receipt["dated_label_completion"].get("assignments") != assignments
        for receipt in receipts.values()
    ):
        from .duplicate_assignments import bind_retained_labels

        # A completed disjoint label plan still applies to these new assignment
        # references. Its owner rebinds the group once, without choosing labels.
        # Keep the original baseline objects and every peer decision untouched.
        receipts = {name: dict(receipt) for name, receipt in receipts.items()}
        affected_ids = {
            member["security_id"]
            for name in changed
            for receipt in (receipts[name], previous[name])
            for member in receipt.get("identity_memberships", ())
        }
        bind_retained_labels(receipts, affected_ids)
    comparison = value.get("comparison", {}).get("comparison", {})
    if comparison.get("mapping_corrections") != {} or comparison.get("candidate_partition_complete") is not True:
        raise LineageError("prepared candidate requires completed assignments and no pricing correction")
    provenance = {
        key: policy[key] for key in receipts[min(changed)].get("correlation_policy", {}) if key in policy
    }
    for name, receipt in receipts.items():
        old = previous[name]
        if name in unchanged:
            # Borrow the selected completed receipt, not a copied candidate
            # pretending that these rows passed through the newer rules.
            if old.get("symbol") != name or old.get("source_sha256") != group.pricing[name]:
                raise LineageError(f"{name}: borrowed peer has a different selected source")
            from .research_admission import _restore_choices

            _restore_choices(receipt)
            continue
        if (
            receipt.get("symbol") != name
            or receipt.get("source_sha256") != group.pricing[name]
            or receipt.get("correlation_policy") != provenance
            or receipt.get("computation_revision") != COMPUTATION_REVISION
            or not isinstance(boundaries[name], dict)
            or not boundaries[name].keys() <= receipt.get("boundaries", {}).keys()
            or any(
                receipt["boundaries"][kind] != old.get("boundaries", {}).get(kind)
                for kind in receipt.get("boundaries", {})
                if kind not in boundaries[name]
            )
            or old.get("symbol") != name
            or old.get("source_sha256") != group.pricing[name]
        ):
            raise LineageError(f"{name}: incomplete prepared candidate binding")
        validate_handoff(receipt)
        accept_observation_choices(receipt)
        for kind in boundaries[name]:
            handoff = selected(receipt, kind)
            if handoff is None or not isinstance(handoff.get("_projection"), dict):
                raise LineageError(f"{name}: prepared assignment projection is missing")
    accepted = {
        name: {
            **{
                kind: body
                for kind, body in value.get("baseline_boundaries", {}).get(name, {}).items()
                if receipt["boundaries"].get(kind) == previous[name]["boundaries"].get(kind)
            },
            **boundaries[name],
        }
        for name, receipt in receipts.items()
    }
    observations = None
    if "selected_observation_bundles" in value:
        from .source_choice_handoff import accept

        revisions = {
            receipt["numerical_source_revision"]["id"]: receipt["numerical_source_revision"]
            for receipt in receipts.values()
            if receipt.get("numerical_source_revision")
        }
        if len(revisions) != 1:
            raise LineageError("prepared selected observations require one completed source revision")
        observations = accept(value["selected_observation_bundles"], next(iter(revisions.values())))
    return replace(
        selection,
        prepared=PreparedCandidate(
            receipts,
            boundaries,
            previous,
            provenance,
            accepted,
            observations,
            execution,
            tuple(sorted(unchanged)),
        ),
    )


def _install_prepared_group(selection, group, context, root, index, sources, *, progress, work_policy, effects):
    from .recovery_handoffs import remember, remember_source

    prepared, store = selection.prepared, Path(selection.store)
    for name, source in sources.items():
        remember_source(store, name, source, group.pricing[name])
    if "receipts" not in effects:
        receipts = deepcopy(prepared.receipts)
        for name, receipt in receipts.items():
            old = prepared.previous[name]
            receipt["input_sources"] = dict(group.pricing)
            for key in (
                "unavailable_pricing",
                "unavailable_obligations",
                "update_obligation_id",
                "evidence_requirements",
                "last_observed_symbol_lookup",
            ):
                if key in old:
                    receipt[key] = deepcopy(old[key])
            receipt["retained_recovery"] = group.completion()
        effects["receipts"] = receipts
        effects["boundaries"] = deepcopy(prepared.boundaries)
    receipts, boundaries = effects["receipts"], effects["boundaries"]
    if work_policy is not None and "stamp" not in effects:
        effects["stamp"] = work_policy.stamp(receipts, sources)
    if prepared.unchanged_sources and "publication_selection" not in effects:
        # The installer owns these new bookkeeping wrappers. Carry their exact
        # objects into storage instead of comparing accepted peer decisions again.
        effects["publication_selection"] = replace(selection, prepared=replace(prepared, receipts=receipts))
    if "published" not in effects:
        if progress:
            progress("lineage_publication", {"symbols": sorted(receipts), "prepared_decision": True})
        try:
            storage.publish(
                store,
                root,
                index,
                receipts,
                boundaries,
                {},
                previous=prepared.previous,
                sources=sources,
                **(
                    {"prepared_selection": effects["publication_selection"]}
                    if prepared.unchanged_sources
                    else {}
                ),
            )
        except BaseException:
            # This newly attempted publication may have installed a frozen
            # journal. Its owning recovery is new work even in the same context.
            context._lineage_recovery_complete = False
            raise
        effects["published"] = {name: index["symbols"][name] for name in receipts}
    if "remembered" not in effects:
        for name, receipt in receipts.items():
            remember(store, "receipt", (name, index["symbols"][name]["sha256"]), receipt)
            for kind, document in prepared.assignments[name].items():
                remember(store, "assignment", (name, kind, receipt["boundaries"][kind]["sha256"]), document)
        effects["remembered"] = True
    if work_policy is not None and "acknowledged" not in effects:
        work_policy.update_index(effects["published"])
        work_policy.accept_completion(receipts, index["symbols"], effects["stamp"])
        effects["acknowledged"] = True


def publish_prepared(selection, context, *, progress=None, accepted_inputs=None, work_policy=None):
    """Install completed output; numerical completion may lend its owning locks."""
    from .pipeline import _current_sources
    from .recovery_handoffs import remember

    store = Path(selection.store)
    prepared = selection.prepared
    # Loan accepted choices before frozen-journal recovery so restoring JSON
    # does not repeat acceptance of those same producer values.
    for name, receipt in prepared.receipts.items():
        for kind, handoff in receipt["assignment_handoffs"].items():
            if "observation_choices" in handoff:
                remember(store, "choices", (name, kind, handoff["generation"]), handoff["observation_choices"])
    if prepared.observations is not None:
        remember(
            store,
            "source_choice_bundles",
            prepared.observations["revision_id"],
            prepared.observations.observations,
        )
    if accepted_inputs is not None:
        root, index, sources, completion = accepted_inputs
        # The numerical owner selected these inputs while retaining both writer
        # and pricing locks. This is its completed acceptance, not another scope
        # requiring repeated selector, source, policy or receipt reads.
        for group in selection.groups:
            _install_prepared_group(
                selection,
                group,
                context,
                root,
                index,
                sources,
                progress=progress,
                work_policy=work_policy,
                effects=completion.setdefault("publication_effects", {}),
            )
        return {
            "failed": 0,
            "recovered": False,
            "previously_completed_groups": 0,
            "published_prepared_groups": len(selection.groups),
            "recomputed_groups": 0,
        }
    with storage.writer_lock(store, accepted_store=context.accept_store()) as root:
        recovered = context.recover_lineage(root)
        policy = context.accept_correlation_policy()
        if (
            prepared.execution_sha256 is not None
            and context.accept_ruleset().execution_sha256 != prepared.execution_sha256
        ):
            raise LineageError("canonical producer selection changed from candidate preparation")
        current = policy.provenance()
        if {k: v for k, v in current.items() if k != "file_sha256"} != {
            k: v for k, v in prepared.policy.items() if k != "file_sha256"
        }:
            raise LineageError("prepared recovery policy changed from accepted comparison")
        fresh_receipts = {
            name: receipt
            for name, receipt in prepared.receipts.items()
            if name not in prepared.unchanged_sources
        }
        if any(receipt.get("research_admission") is not None for receipt in fresh_receipts.values()):
            from .research_admission import require_canonical_applicability

            require_canonical_applicability(replace(prepared, receipts=fresh_receipts), context.accept_ruleset())
        with storage.publication_lock(root):
            index = context.select_index(root)
        pending, completed = selection.select(index)
        for group in pending:
            with storage.pricing_locks(store, group.members, known=index["symbols"]):
                sources = _current_sources(store, group.members, known=index["symbols"])
                group.accept_sources(
                    group.members, {name: storage.document_digest(source) for name, source in sources.items()}
                )
                _install_prepared_group(
                    selection,
                    group,
                    context,
                    root,
                    index,
                    sources,
                    progress=progress,
                    work_policy=work_policy,
                    effects={},
                )
        return {
            "failed": 0,
            "recovered": recovered,
            "previously_completed_groups": len(completed),
            "published_prepared_groups": len(pending),
            "recomputed_groups": 0,
        }

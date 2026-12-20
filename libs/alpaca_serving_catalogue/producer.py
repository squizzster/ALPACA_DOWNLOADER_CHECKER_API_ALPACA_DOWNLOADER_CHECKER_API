"""Offline bootstrap and bounded recovery of complete affected serving groups."""

import sqlite3
from contextlib import ExitStack
from pathlib import Path

from libs.alpaca_lineage_build import recovery_handoffs
from libs.alpaca_lineage_build import storage as lineage
from libs.common.debug_trace import span, traced
from libs.common.store_lock import operation_lock
from libs.common.work_scope import accept_expansion

from . import export_inputs, gap_adoption, preparation, storage, work
from .contract import CatalogueError, policy, validate_version
from .policy import (
    adopt_validated_available_ranges,
    adopt_validated_gap_suffix,
    adoptable_available_records,
    adoptable_gap_records,
    evaluate,
)


def _index(store):
    lineage.check_store(store)
    root = store / "end_of_day/lineage"
    if not (root / "index.sqlite3").exists():
        raise CatalogueError("lineage index missing; publish lineage before catalogue bootstrap")
    with lineage.publication_lock(root):
        if (root / ".pending.json").exists():
            raise CatalogueError("lineage publication pending; resume its owner first")
        return lineage.read_index(root)


def _components(entries, pending, controls):
    """Use published current membership and previous contributions only."""
    # Both membership projections are completed handoffs. Their union determines
    # the complete replacement closure, including old contributions to remove.
    # DO NOT rediscover dependencies by opening receipts or ticker directories.
    done = set()
    members, groups = controls["members"], controls["groups"]
    for seed in sorted(pending):
        if seed in done:
            continue
        selected = {seed}
        while True:
            expanded = set(selected)
            for symbol in tuple(expanded):
                expanded.update(entries.get(symbol, {}).get("group_members", ()))
                key = members.get(symbol)
                if key is not None:
                    expanded.update(groups[key]["references"]["lineage"])
            if expanded == selected:
                break
            selected = expanded
        done.update(selected)
        yield selected


def _assess(store, locks, reader, writer_view, symbol, references, previous, rebuild):
    attempt = preparation.begin(store, references, previous, rebuild)
    if attempt is not None and attempt.decision is not None:
        if attempt.selectors is None:
            raise CatalogueError("interrupted decision lacks pricing selectors; resume the serving owner")
        return preparation.resume(locks, store, writer_view, attempt), False
    group = locks.enter_context(
        reader._open_group(
            symbol,
            expected=references,
            include_unresolved=True,
            shared_cache=True,
            writer_view=writer_view,
        )
    )
    if group.references != references:
        raise CatalogueError("published input group differs from selected closure")
    if attempt is not None:
        # ExitStack unwinds this callback before releasing this group's locks.
        locks.push(lambda kind, error, trace: attempt.on_failure(store, error))
    evaluated = evaluate(
        group,
        previous,
        **({"rebuild_projection": True} if rebuild else {}),
        **({"attempt": attempt} if attempt is not None else {}),
    )
    if attempt is not None:
        attempt.evaluated(evaluated)
    evaluated["metadata_evidence"] = group.metadata_evidence(evaluated["securities"])
    return evaluated, True


def _matches(group, entries) -> bool | None:
    """Return the lineage match, or None when policy precludes any reuse."""
    if group["policy"] != policy():
        return None
    return all(
        (entries[name]["sha256"] if name in entries else None) == expected
        for name, expected in group["references"]["lineage"].items()
    )


def preview(store, *, bootstrap=False, rebuild=False):
    """No writes/recovery, no receipts or payloads, and no provider access."""
    store = Path(store).absolute()
    index = _index(store)
    blockers = []
    try:
        controls = storage.controls(store, incomplete=bootstrap or rebuild, old_policy=rebuild)
    except CatalogueError as error:
        if not (bootstrap or rebuild) or storage.path(store).exists():
            blockers.append(str(error))
        controls = {"groups": {}, "members": {}}
    if bootstrap or rebuild:
        pending = {s: e["sha256"] for s, e in index["symbols"].items()}
    else:
        try:
            pending = work.read(store)
            if "state" in controls:
                pending = pending.keys() | gap_adoption.select(store, controls).keys()
        except CatalogueError as error:
            blockers.append(str(error))
            pending = {}
    components = list(_components(index["symbols"], pending, controls))
    selected = set().union(*components) if components else set()
    indexed = selected & index["symbols"].keys()
    membership_reads = sum("group_members" not in index["symbols"][symbol] for symbol in indexed)
    return {
        "mode": "plan",
        "operation": "rebuild" if rebuild else "bootstrap" if bootstrap else "update",
        "selected_symbols": sorted(selected),
        "affected_components": None if membership_reads else len(components),
        "membership_projection_receipts": membership_reads,
        "indexed_sources": len(indexed),
        "receipt_reads_upper_bound": len(indexed) + membership_reads,
        "source_manifest_reads_upper_bound": len(indexed),
        "assignment_documents_upper_bound": 3 * len(indexed),
        "distinct_pricing_boundary_manifests_upper_bound": 3 * len(indexed),
        "distinct_pricing_payloads_upper_bound": 24 * len(indexed),
        "price_read_scope": "published append scopes reuse completed history checks and read only suffix-containing payloads; replacement, changed ownership or changed historical source selection reevaluates affected histories; matching decisions require no payload reads",
        "derived_publications_upper_bound": len(components) + int(bootstrap or rebuild),
        "provider_requests": 0,
        "identity_rule_executions": 0,
        "pricing_writes": 0,
        "blockers": blockers,
    }


def _project_group_members(root, index):
    """Explicit bounded bootstrap migration; receipt bodies stay batch scoped."""
    from libs.alpaca_lineage_build.acquisition import unavailable_pricing

    missing = [name for name, entry in index["symbols"].items() if "group_members" not in entry]
    for offset in range(0, len(missing), 128):
        updates = {}
        for name in missing[offset : offset + 128]:
            receipt = lineage.read_receipt(root, name, index)
            updates[name] = {
                **index["symbols"][name],
                "group_members": sorted(set(receipt["input_sources"]) | set(unavailable_pricing(receipt))),
            }
        with lineage.publication_lock(root, exclusive=True):
            index["projection_state"] = lineage._update_index(root, updates)
        index["symbols"].update(updates)
    return len(missing)


@traced("serving_supported_gap_recovery")
def adopt_supported_gap_suffixes(store, symbols):
    """Review only the selected exact existing gap decisions at their serving owner."""
    from alpaca_end_of_day import StandaloneReader

    store = Path(store).absolute()
    symbols = set(symbols)
    if not symbols:
        raise CatalogueError("supported gap recovery requires explicit symbols")
    report = {"changes": [], "skipped": [], "published_components": 0, "numerical_bars_checked": 0}
    with operation_lock(store, exclusive=True, wait=True), lineage.writer_snapshot(store) as writer:
        if (writer.root / ".pending.json").exists():
            raise CatalogueError("lineage publication pending; resume its owner first")
        controls = storage.controls(store)
        state = controls["state"]
        entries = writer.index()["symbols"]
        selected = {}
        for name in symbols:
            key = controls["members"].get(name)
            if key is None or not controls["groups"][key]["ineligible_identities"]:
                continue
            if name in controls["groups"][key].get("supported_gap_symbols", ()):
                continue
            selected.setdefault(key, set()).add(name)
        accepted = storage.read_groups(store, selected, generation=state["generation"]) if selected else {}
        reader = StandaloneReader(store, wait=True, cache_bytes=0)
        for key, names in sorted(selected.items()):
            old = accepted[key]
            if not _matches(old, entries):
                report["skipped"].append({"symbols": sorted(names), "reason": "input_generation_changed"})
                continue
            records = adoptable_gap_records(old)
            if not records:
                report["skipped"].append({"symbols": sorted(names), "reason": "no_accepted_gap_checkpoint"})
                continue
            references = old["references"]
            accept_expansion(store, references["lineage"], anchors=names, authority="serving_recovery")
            with reader._open_group(
                key,
                expected=references,
                include_unresolved=True,
                writer_view=writer,
            ) as group:
                adopted = adopt_validated_gap_suffix(group, old, names, records)
                if adopted is None:
                    report["skipped"].append({"symbols": sorted(names), "reason": "no_supported_gap_suffix"})
                    continue
                updated, records = adopted
                updated["metadata_evidence"] = group.metadata_evidence(updated["securities"])
                state = storage.publish_supported_gap_ranges(
                    store, controls["groups"][key], updated, records, state, names
                )
                report["published_components"] += 1
                report["changes"].append(
                    {
                        "symbols": sorted(names),
                        "references": references,
                        "previous_decision_generation": old["decision_generation"],
                        "securities": records,
                    }
                )
    return {**report, "catalogue_generation": state["generation"]}


@traced("serving_available_ranges_recovery")
def adopt_available_gap_ranges(store, symbols, *, completed_absences=None):
    """Expand selected gap-only publications using their completed history checkpoints."""
    from alpaca_end_of_day import StandaloneReader

    store = Path(store).absolute()
    symbols = set(symbols)
    if not symbols:
        raise CatalogueError("available-range recovery requires explicit symbols")
    report = {"changes": [], "skipped": [], "published_components": 0, "numerical_bars_checked": 0}
    with operation_lock(store, exclusive=True, wait=True), lineage.writer_snapshot(store) as writer:
        if (writer.root / ".pending.json").exists():
            raise CatalogueError("lineage publication pending; resume its owner first")
        controls = storage.controls(store, incomplete=True, symbols=sorted(symbols), expand_groups=True)
        state = controls["state"]
        entries = writer.index()["symbols"]
        selected = {}
        for name in sorted(symbols):
            key = controls["members"].get(name)
            if key is None:
                continue
            selection = controls["groups"][key]
            if not selection.get("partial_gap") or name in selection.get("available_ranges_symbols", ()):
                continue
            if not _matches(selection, entries):
                report["skipped"].append({"symbols": [name], "reason": "input_generation_changed"})
                continue
            selected.setdefault(key, set()).add(name)
        accepted = storage.read_groups(store, selected, generation=state["generation"]) if selected else {}
        reader = StandaloneReader(store, wait=True, cache_bytes=0)
        for key, names in sorted(selected.items()):
            old = accepted[key]
            records = adoptable_available_records(
                old,
                completed_absences=(completed_absences or {}).get(key),
                store=store,
                group_key=key,
            )
            if not records:
                report["skipped"].append(
                    {"symbols": sorted(names), "reason": "no_accepted_available_checkpoint"}
                )
                continue
            references = old["references"]
            accept_expansion(store, references["lineage"], anchors=names, authority="serving_recovery")
            with reader._open_group(
                key, expected=references, include_unresolved=True, writer_view=writer
            ) as group:
                adopted = adopt_validated_available_ranges(group, old, records)
                if adopted is None:
                    report["skipped"].append(
                        {"symbols": sorted(names), "reason": "no_supported_available_ranges"}
                    )
                    continue
                updated, records = adopted
                updated["metadata_evidence"] = group.metadata_evidence(updated["securities"])
                state = storage.publish_supported_gap_ranges(
                    store,
                    controls["groups"][key],
                    updated,
                    records,
                    state,
                    set(references["lineage"]),
                    marker="available_ranges_symbols",
                )
                report["published_components"] += 1
                report["changes"].append(
                    {
                        "symbols": sorted(references["lineage"]),
                        "references": references,
                        "previous_decision_generation": old["decision_generation"],
                        "securities": records,
                    }
                )
    return {**report, "catalogue_generation": state["generation"]}


@traced("serving")
def maintain(
    store,
    *,
    symbols=None,
    bootstrap=False,
    rebuild=False,
    progress=None,
    context=None,
    selected_index=None,
    selected_controls=None,
):
    from alpaca_end_of_day import StandaloneReader

    store = Path(store).absolute()
    scope = None if symbols is None else set(symbols)
    recovery_members = getattr(context, "owner_recovery_members", None)
    if recovery_members is not None and scope != set(recovery_members):
        raise CatalogueError("accepted-owner recovery must retain its selected serving scope")
    if scope is not None and (bootstrap or rebuild):
        raise ValueError("catalogue bootstrap and rebuild select all indexed groups")
    if selected_controls is not None and (
        bootstrap or rebuild or context is None or selected_controls is not context.serving
    ):
        raise CatalogueError("selected serving controls require their accepted update context")
    # This is an offline lineage consumer. Holding the worker serializes selection,
    # work seeding and acknowledgement with lineage without a universe file crawl.
    # Shared pricing locks still protect each newly evaluated group through commit.
    accepted_store = lineage.accept_store(store) if context is None else context.accept_store()
    result = {
        "complete": False,
        "failed": 0,
        "evaluated_groups": 0,
        "reused_groups": 0,
        "reused_history_prefixes": 0,
        "full_history_evaluations": 0,
        "checked_bars": 0,
        "published_components": 0,
        "failures": [],
        "offline_reviews": [],
        "provider_requests": 0,
        "identity_rule_executions": 0,
        "pricing_writes": 0,
    }
    # The pipeline explicitly lends its completed selection after preserving
    # operation exclusion or checking actual lock-gap applicability. Generic
    # contexts alone do not establish that lifetime; ordinary calls still select
    # current controls below. Neither path authenticates upstream payloads.
    controls = selected_controls
    if not (bootstrap or rebuild):
        # Native rollback belongs to this owner. Missing/incompatible boundaries
        # still fail before creating anything or upgrading the lineage protocol.
        validate_version()
        try:
            selected_state = (
                controls["state"]
                if controls is not None
                else storage.selector_state(store, recover=True, incomplete=scope is not None)
            )
        except (RuntimeError, OSError, ValueError, sqlite3.Error) as error:
            raise CatalogueError(
                "cannot read serving catalogue; run alpaca-cli-eod catalogue bootstrap --store PATH"
            ) from error
    elif not (store / "end_of_day/lineage/index.sqlite3").exists():
        raise CatalogueError("lineage index missing; publish lineage before catalogue bootstrap")
    with lineage.writer_snapshot(
        store, accepted_store=accepted_store, context=context, selected_index=selected_index
    ) as writer_view:
        root = writer_view.root
        if (root / ".pending.json").exists():
            raise CatalogueError("lineage publication pending; resume its owner first")
        intentions, matching_groups = {}, {}
        reviews = {}
        if not (bootstrap or rebuild):
            selected_state = (
                controls["state"]
                if controls is not None
                else storage.selector_state(store, incomplete=scope is not None)
            )
            # The worker opened the index for native transaction recovery before
            # this read. An empty queue needs no membership reload or payloads.
            pending = work.read(store)
            intentions = export_inputs.pending_lineage(store)
            if "gap_suffix_reviews" not in selected_state and scope is None:
                if controls is None:
                    controls = storage.controls(store)
                reviews = gap_adoption.select(store, controls, publish=True)
                selected_state = controls["state"]
            else:
                reviews = selected_state.get("gap_suffix_reviews", {})
            if (not pending and not intentions and not reviews) or scope == set():
                outstanding = export_inputs.pending_counts(store, scope)
                return {
                    **result,
                    "complete": not any(outstanding.values()),
                    "pending_symbols": [],
                    "pending_export_inputs": outstanding,
                    "generation": selected_state["generation"],
                    "catalogue_complete": selected_state["complete"],
                }
            # The complete empty queue is authoritative. Only selected work
            # needs the catalogue's group/member map; do not load it for a no-op.
            # An explicit lineage scope may finish its own obligations while
            # catalogue bootstrap remains incomplete. This private owner view
            # must not enter the context used by public/daily selectors, nor
            # authorize a global completion or an implicit bootstrap.
            controls = (
                controls
                if controls is not None
                else (
                    storage.controls(store, incomplete=True)
                    if not selected_state["complete"]
                    else storage.controls(store)
                    if context is None
                    else context.select_serving()
                )
            )
        index = writer_view.index()
        entries = index["symbols"]
        if not (bootstrap or rebuild) and intentions:
            # The owner journal is absent under this worker lock. A compact
            # completed serving selection matching the index is authoritative:
            # finish stale intentions without replaying its upstream work.
            acknowledged = {}
            if scope is None:
                applicable = intentions.keys()
            else:
                # A focused request owns the complete selected published
                # component, including a peer's abandoned intention when the
                # current index and catalogue already select the same decision.
                selected_groups = {
                    controls["members"][symbol] for symbol in scope if symbol in controls["members"]
                }
                applicable = {
                    symbol for symbol in intentions if controls["members"].get(symbol) in selected_groups
                }
            for symbol in applicable:
                key = controls["members"].get(symbol)
                prior = controls["groups"].get(key)
                if key not in matching_groups:
                    matching_groups[key] = _matches(prior, entries) if prior is not None else None
                if matching_groups[key]:
                    acknowledged[symbol] = intentions[symbol]
            export_inputs.reconcile_lineage(store, acknowledged, controls["state"]["generation"])
            result["reconciled_export_inputs"] = len(acknowledged)
        # A legacy catalogue predates producer invalidation. Only explicit
        # bootstrap/rebuild may establish its applicability, by opening each
        # selected group through the normal generation-bound reader. Numerical
        # checkpoints remain accepted and are reused by evaluation.
        rebind_exports = (bootstrap or rebuild) and (
            not storage.path(store).exists() or not export_inputs.ready(store)
        )
        export_bindings = (
            export_inputs.bound_groups(store) if rebind_exports and storage.path(store).exists() else {}
        )
        if rebuild:
            work.upgrade(store)
        if rebuild and storage.path(store).exists():
            from .gaps import PROJECTION_VERSION, migrate_projections

            prior_controls = storage.controls(store, incomplete=True, old_policy=True)
            if prior_controls["state"]["policy"] == policy() and any(
                group.get("late_bar_repairs", {}).get("version") != PROJECTION_VERSION
                for group in prior_controls["groups"].values()
            ):
                migrated = migrate_projections(store, prior_controls, progress=progress)
                if not rebind_exports:
                    outstanding = export_inputs.pending_counts(store)
                    return {
                        **result,
                        **migrated,
                        "reused_groups": migrated["projection_groups"],
                        "complete": migrated["catalogue_complete"] and not any(outstanding.values()),
                        "operation": "projection_migration",
                        "pending_symbols": sorted(work.read(store)),
                        "pending_export_inputs": outstanding,
                    }
        # This accepted view remains pinned by the lineage worker and is passed
        # intact to selected-group readers below. Bootstrap updates this same
        # view after its explicit membership migration; steady state never scans
        # receipt bodies to repair a missing membership projection.
        if bootstrap or rebuild:
            storage.initialize(store, rebuild=rebuild)
            intentions = export_inputs.pending_lineage(store, initializing=True)
            result["membership_projection_receipts"] = _project_group_members(root, index)
            with lineage.publication_lock(root, exclusive=True):
                work.seed(store, entries)
        if controls is None:
            controls = storage.controls(store, incomplete=True)
            pending = work.read(store)
        if bootstrap or rebuild:
            reviews = gap_adoption.select(store, controls, publish=True)
        scheduled = set(pending) | reviews.keys()
        reader = StandaloneReader(store, wait=True, cache_bytes=64 * 1024 * 1024)
        selected = set()
        for component in _components(entries, scheduled if scope is None else scope, controls):
            if not component & scheduled:
                continue
            accept_expansion(store, component, anchors=component & scheduled, authority="serving_component")
            selected.update(component)
            previous = {controls["members"][n] for n in component if n in controls["members"]}
            groups, covered = [], set()
            tracing = ExitStack()
            details = tracing.enter_context(span("serving_component", symbols=sorted(component)))
            before = {
                key: result[key]
                for key in (
                    "reused_groups",
                    "evaluated_groups",
                    "reused_history_prefixes",
                    "full_history_evaluations",
                    "checked_bars",
                    "published_components",
                )
            }
            try:
                with ExitStack() as locks:
                    retained = set()
                    targets = {s: pending[s] for s in component if s in pending}
                    candidates = {}
                    proof_targets = {}
                    for key in sorted(previous):
                        prior = controls["groups"][key]
                        # This completed selector already proves the published
                        # decision. Matching references need no receipt/payload
                        # audit, and a policy rebuild never reacquires pricing.
                        # DO NOT CHANGE BACK: a durable queue entry alone is not
                        # a data change. A completed matching decision needs only
                        # acknowledgement, not evaluation or republication.
                        bound = not rebind_exports or export_bindings.get(key) == prior["decision_generation"]
                        if not bound or key in reviews:
                            continue
                        if key not in matching_groups:
                            matching_groups[key] = _matches(prior, entries)
                        if matching_groups[key] is None:
                            continue
                        if matching_groups[key]:
                            retained.add(key)
                            covered.update(prior["references"]["lineage"])
                            result["reused_groups"] += 1
                            continue
                        # Only a lineage-only change can retarget a decision.
                        # The selected index already names the pricing generations.
                        refs = prior["references"]
                        if targets and all(
                            entries.get(name, {}).get("source_sha256") == generation
                            for name, generation in refs["pricing"].items()
                        ):
                            candidates[key] = prior
                            proof_targets.update((s, targets[s]) for s in refs["lineage"] if s in targets)
                    handoffs = work.read_handoffs(store, proof_targets) if proof_targets else ()
                    for key, prior in candidates.items():
                        handoff = next(
                            (
                                proof
                                for proof in handoffs
                                if (
                                    prior["references"]["lineage"] == proof["lineage_before"]
                                    and prior["references"]["pricing"] == proof["pricing"]
                                    and (
                                        "historical_listings" not in proof
                                        or (proof["group_key"], proof["decision_generation"])
                                        == (key, prior["decision_generation"])
                                    )
                                    and all(
                                        (entries[name]["sha256"] if name in entries else None) == token
                                        for name, token in proof["lineage_after"].items()
                                    )
                                )
                            ),
                            None,
                        )
                        if handoff is not None:
                            controls["state"] = storage.retarget_decision(store, key, handoff, controls["state"])
                            prior["references"]["lineage"] = handoff["lineage_after"]
                            retained.add(key)
                            covered.update(handoff["lineage_after"])
                            result["reused_groups"] += 1
                            result["published_components"] += 1
                    replaced = previous - retained
                    # A selected lineage producer may already have borrowed the
                    # exact serving group to cut new metadata at its accepted
                    # session dates. Unrelated groups retain the normal read path.
                    borrowed = (
                        getattr(context, "dated_label_serving_groups", {})
                        if getattr(context, "store", None) == store
                        else {}
                    )
                    prior_groups = {
                        key: borrowed[key]
                        for key in replaced
                        if key in borrowed
                        and borrowed[key]["decision_generation"]
                        == controls["groups"][key]["decision_generation"]
                    }
                    missing = replaced - prior_groups.keys()
                    if missing:
                        prior_groups.update(
                            storage.read_groups(store, missing, generation=controls["state"]["generation"])
                        )
                    if "gap_suffix_reviews" in controls["state"]:
                        # The catalogue screen covers its own policy only. During
                        # an explicit policy migration the selected group can still
                        # reuse an identical held checkpoint through select_prefixes.
                        prior_groups = {
                            key: {**group, "_legacy_gap_starts": reviews.get(key, {})}
                            if group["policy"] == controls["state"]["policy"]
                            else group
                            for key, group in prior_groups.items()
                        }
                    component_entries = {symbol for symbol in component if symbol in entries}
                    for symbol in sorted(component_entries):
                        if symbol in covered:
                            continue
                        if "group_members" not in entries[symbol]:
                            raise CatalogueError("group membership projection missing; run catalogue bootstrap")
                        members = entries[symbol]["group_members"]
                        references = {
                            "lineage": {
                                name: entries[name]["sha256"] if name in entries else None for name in members
                            },
                            "pricing": {
                                name: entries[name]["source_sha256"] for name in members if name in entries
                            },
                        }
                        if not references["lineage"].keys() <= component:
                            raise CatalogueError("published input group exceeds selected closure")
                        evaluated, fresh = _assess(
                            store,
                            locks,
                            reader,
                            writer_view,
                            symbol,
                            references,
                            tuple(prior_groups.values()),
                            rebuild,
                        )
                        if fresh:
                            for counter, count in evaluated["validation_work"].items():
                                result[counter] += count
                            result["evaluated_groups"] += 1
                        else:
                            result["reused_groups"] += 1
                        groups.append(evaluated)
                        if evaluated.get("offline_ownership"):
                            from .offline import projection as offline_projection

                            result["offline_reviews"].append(
                                {"group": evaluated["locator"], **offline_projection(evaluated)}
                            )
                        covered.update(evaluated["references"]["lineage"])
                    if component_entries - covered:
                        raise CatalogueError("selected catalogue component is incomplete")
                    if replaced or groups:
                        controls["state"] = storage.commit(
                            store,
                            replaced,
                            groups,
                            **(
                                {"held_lineage": {s: intentions[s] for s in component if s in intentions}}
                                if intentions
                                else {}
                            ),
                        )
                        if context is not None:
                            context.serving = None
                        result["published_components"] += 1
                    # Commit is authoritative after interruption. Next invocation
                    # matches these input references and skips every calculation.
                    if targets:
                        work.acknowledge(store, targets)
                    recovery_handoffs.serving_finished(store, component, controls["state"]["generation"])
                if progress:
                    progress("serving_catalogue", {"state": "completed", "symbols": sorted(component)})
            except (RuntimeError, OSError, ValueError) as error:
                details.update(status="error", error_type=type(error).__name__)
                result["failed"] += 1
                result["failures"].append(
                    {
                        "symbols": sorted(component),
                        "error": str(error),
                        **({"outcome": error.outcome} if hasattr(error, "outcome") else {}),
                    }
                )
            except BaseException as error:
                details.update(status="aborted", error_type=type(error).__name__)
                raise
            finally:
                details.update({key: result[key] - before[key] for key in before})
                tracing.close()
        remaining = work.read(store).keys() | controls["state"].get("gap_suffix_reviews", {}).keys()
        result["pending_symbols"] = sorted(remaining & selected if scope is not None else remaining)
        result["pending_export_inputs"] = export_inputs.pending_counts(store, scope)
        if (
            not result["pending_symbols"]
            and not result["failed"]
            and not any(result["pending_export_inputs"].values())
        ):
            state = storage.finish_bootstrap(store) if bootstrap or rebuild else controls["state"]
            result["complete"] = True
            result["generation"] = state["generation"]
        result["catalogue_complete"] = controls["state"]["complete"]
        if bootstrap or rebuild:
            result["catalogue_complete"] = result["complete"]
    return result


def status(store, *, controls=None, pending=None, adopt_gap_suffixes=False):
    store = Path(store).absolute()
    controls = storage.controls(store, incomplete=True) if controls is None else controls
    pending = work.read(store) if pending is None else pending
    groups = controls["groups"]
    reviews = gap_adoption.select(store, controls, publish=adopt_gap_suffixes)
    return {
        "generation": controls["state"]["generation"],
        "coverage_complete": controls["state"]["complete"],
        "groups": len(groups),
        "online_identities": sum(g["online_identities"] for g in groups.values()),
        "ineligible_identities": sum(g["ineligible_identities"] for g in groups.values()),
        "pending_symbols": sorted(set(pending) | reviews.keys()),
        "offline_reviews": [
            {"group": key, **group["offline_ownership"]}
            for key, group in sorted(groups.items())
            if group.get("offline_ownership")
        ],
    }

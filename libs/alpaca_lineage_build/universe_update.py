"""Discovery, registration and selective reconciliation around pricing/lineage owners."""

from collections import ChainMap
from pathlib import Path

from libs.alpaca_pricing_download import storage as pricing_storage
from libs.alpaca_pricing_download.acquire import acquire_selected
from libs.alpaca_pricing_download.check_summary import assert_current, pending_symbols
from libs.alpaca_pricing_download.download import request_end
from libs.alpaca_pricing_download.update_checks import read_checks
from libs.alpaca_recovery_registry import DEFAULT_REGISTRY
from libs.common.debug_trace import traced

from . import storage, universe_plan, universe_state
from .catalogue import observe_catalogue
from .comparison_route_review import review_routes
from .comparison_routes import dated_route_selector, route_selector
from .context import accept_context, recover_and_accept_correlation_policy
from .contract import LineageError
from .metadata import EvidenceClient
from .pipeline import run_lineage
from .refresh import refresh_required_history
from .registration import command_policy
from .selection import pricing_group_keys
from .update import update_everything
from .work_contract import (
    WorkPolicy,
    acknowledge_numerical_completions,
    acquisition_fingerprint,
    auxiliary_work,
    numerical_satisfied,
    pricing_target,
    restriction,
)


@traced("recovery")
def recover_publications(store, *, context=None):
    """Roll forward known journals only; retry selection owns subsequent network work."""
    # Named owner controls bound recovery. DO NOT replace missing controls with
    # an implicit filesystem census or use recovery to acquire fresh evidence.
    accepted_store = storage.accept_store(store) if context is None else context.accept_store()
    selected = set(pending_symbols(store)) | set(read_checks(store)["checks"])
    recovered = []
    for symbol in sorted(selected):
        root = pricing_storage.published_path(store, f"end_of_day/pricing/{symbol}")
        if (root / ".pending.json").exists():
            with pricing_storage.ticker_lock(root, exclusive=True):
                if pricing_storage.recover(root):
                    recovered.append(symbol)
    with storage.writer_lock(store, accepted_store=accepted_store) as root:
        lineage = context.recover_lineage(root) if context is not None else storage.recover(store, root)
    return {"pricing_recovered": recovered, "lineage_recovered": lineage, "failed": 0}


@traced("plan")
def plan_update(
    store, end_date, *, identity_client, registry=DEFAULT_REGISTRY, retry_blocked=False, coalesce_late_bars=True
):
    end = request_end(end_date).date().isoformat()
    # Planning is read-only and does not recover journals, but it still uses
    # policy-bearing lineage projections. Reject an invalid live policy before
    # the catalogue client can issue a request.
    context = accept_context(store)
    context.accept_correlation_policy()
    # Accept every local selector needed to derive work before observing the
    # provider. A missing boundary is a blocker, not permission to perform an
    # otherwise unbounded catalogue request and then discover that no plan can
    # be built from it.
    try:
        accepted = universe_plan.boundaries(
            store, registry, context=context, coalesce_late_bars=coalesce_late_bars
        )
    except (RuntimeError, OSError, ValueError) as error:
        return {
            "mode": "plan",
            "end_exclusive": end,
            "blockers": [str(error)],
            "catalogue_observed_at_utc": None,
            "catalogue_records": 0,
            "selection_metadata_http_requests_observed": 0,
        }
    metadata_before = identity_client.request_count
    observation = observe_catalogue(identity_client)
    evidence = EvidenceClient(identity_client, observation=observation)
    selection = universe_plan.select_work(accepted, observation, evidence, end, retry_blocked=retry_blocked)
    report = universe_plan.preview(
        accepted,
        selection,
        observation,
        end,
        metadata_requests=identity_client.request_count - metadata_before,
    )
    pending = accepted["checks"]["checks"]
    if pending:
        report["pending_lineage_symbols"] = sorted(pending)
        report["blockers"].append("pending producer work must finish before the final execution scope is known")
    return report


@traced("update")
def run_update(
    store,
    end_date=None,
    *,
    pricing_client,
    identity_client,
    registry=DEFAULT_REGISTRY,
    workers=3,
    progress=None,
    retry_blocked=False,
    coalesce_late_bars=True,
    debug=None,
):
    # The controller lends completed native values between the same stage owners.
    # Independent JSON APIs remain adapters, outside ordinary update execution.
    from libs.alpaca_pipeline.prepare import StageExecutionError
    from libs.alpaca_pipeline.runner import run_native

    document = {
        "schema": "alpaca.pipeline.request",
        "schema_version": 1,
        "operation": "daily_update",
        "store": str(Path(store).absolute()),
        "registry": str(Path(registry).absolute()),
        "through": None,
        "options": {
            "workers": workers,
            "retry_blocked": retry_blocked,
            "coalesce_late_bars": coalesce_late_bars,
        },
        "debug": debug or {"enabled": False},
    }
    if end_date is not None:
        # This is an already selected exclusive boundary, including legacy
        # non-session boundaries. Preserve it; do not round it a second time.
        document["end_exclusive"] = end_date
    try:
        return run_native(
            document, pricing_client=pricing_client, identity_client=identity_client, progress=progress
        )
    except StageExecutionError as error:
        # Preserve the command's incomplete-data report without running any
        # dependent stage or treating an error report as a completed handoff.
        return error.result


def prepare_locked(
    store,
    end,
    *,
    pricing_client,
    identity_client,
    registry,
    workers,
    progress,
    retry_blocked,
    coalesce_late_bars,
    context,
    result,
):
    """Complete baseline restoration and initial selection under the operation lock."""

    with universe_state.mutation_handoff() as mutations:
        prepared = _prepare_locked(
            store,
            end,
            pricing_client=pricing_client,
            identity_client=identity_client,
            registry=registry,
            workers=workers,
            progress=progress,
            retry_blocked=retry_blocked,
            coalesce_late_bars=coalesce_late_bars,
            context=context,
            result=result,
        )
        if "policy" in prepared:
            prepared["workflow_revision"] = mutations["revision"]
        return prepared


def _prepare_locked(
    store,
    end,
    *,
    pricing_client,
    identity_client,
    registry,
    workers,
    progress,
    retry_blocked,
    coalesce_late_bars,
    context,
    result,
):
    """Complete baseline restoration and initial selection under the operation lock."""
    registered = set()

    @traced("registration")
    def register(symbols):
        additions = set(symbols) - registered
        if additions:
            universe_state.register(store, additions, registry=registry)
            registered.update(additions)

    # Finish already-journaled publication with its original inputs. New
    # dependency acquisitions are explicitly capped by this invocation.
    if progress:
        progress("recovery", {"state": "started"})
    # Finish every owner journal under its frozen provenance before the new
    # runtime policy is loaded. A broken new YAML file cannot strand an
    # already-recorded valid transaction.
    context.select_serving(recover=True)
    recovered = recover_publications(store, context=context)
    if progress:
        progress("recovery", {"state": "completed", **recovered})
    result["stages"]["recovery"] = recovered
    if recovered["failed"]:
        result["failed"] = recovered["failed"]
        return result
    context.accept_correlation_policy()

    from .projection import require_complete

    root = store / "end_of_day/lineage"
    # Recovery may have replaced the selector; accept its current boundary
    # only after authorizing the policy for all new work.
    context.index = None
    with storage.writer_lock(store, accepted_store=context.accept_store()), storage.publication_lock(root):
        context.index = storage.read_index(root)
        require_complete(context.index)
    numerical = universe_state.read_numerical_work(store)
    if numerical["work"]:
        from .numerical_recovery import resume as resume_numerical

        acknowledge_numerical_completions(store, numerical["work"], context.index["symbols"], numerical["work"])
        deferred = [
            {"symbol": name, "reason": reason}
            for name, item in numerical["work"].items()
            if item.get("required_numerical_completion") is not None
            and (reason := restriction(item, end, retry_blocked=retry_blocked))
        ]
        numerical_policy = WorkPolicy(store, context.index, numerical["work"], deferred, end, context=context)
        finished, failed, visited = [], [], set()
        for name in sorted(numerical["work"]):
            required = numerical["work"][name].get("required_numerical_completion")
            if required is None:
                continue
            operation_id = required.get("operation_id") if isinstance(required, dict) else None
            visit_key = operation_id or ("invalid", name)
            if visit_key in visited:
                continue
            visited.add(visit_key)
            try:
                selection = numerical_policy.numerical_selection(name)
                if selection is None:
                    continue
                numerical_policy.check(selection.symbols)
                finished.append(
                    resume_numerical(selection, context=context, work_policy=numerical_policy, progress=progress)
                )
            except (RuntimeError, OSError, ValueError) as error:
                affected = set(numerical["work"][name].get("required_group", ())) | {name}
                numerical_policy.fail(affected, error, stage="numerical_completion")
                failed.append({"symbols": sorted(affected), "error": str(error)})
        numerical_policy.acknowledge()
        result["stages"]["numerical_completion"] = {
            "results": finished,
            "failed": len(failed),
            "failures": failed,
        }
        if failed:
            result["failed"] += len(failed)
            # The selected requirement below excludes only its affected group
            # from maintenance. Independent groups can still complete. A frozen
            # global journal must finish before any later publication proceeds.
            if storage.path_at(root, ".pending.json").exists():
                result["blockers"] = ["pending numerical publication must finish before new work"]
                return result
    from libs.alpaca_serving_catalogue import work as serving_work

    pending_serving = serving_work.read(store)
    mapping = universe_state.read_mapping_work(store)
    if mapping["work"]:
        deferred = [
            {"symbol": name, "reason": reason}
            for name, item in mapping["work"].items()
            if not numerical_satisfied(item, context.index["symbols"].get(name, {}).get("projection"))
            and (reason := restriction(item, end, retry_blocked=retry_blocked))
        ]
        mapping_policy = WorkPolicy(store, context.index, mapping["work"], deferred, end, context=context)
        selected_mapping = [
            name
            for name in sorted(mapping["work"])
            if mapping_policy.allowed({name})
            and not numerical_satisfied(
                mapping["work"][name], context.index["symbols"].get(name, {}).get("projection")
            )
        ]
        value = (
            run_lineage(
                store,
                selected_mapping,
                identity_client=identity_client,
                pricing_client=pricing_client,
                end_date=end,
                work_policy=mapping_policy,
                context=context,
                progress=progress,
            )
            if selected_mapping
            else {"failed": 0, "results": []}
        )
        mapping_policy.acknowledge()
        result["stages"]["numerical_mapping"] = value
        result["failed"] += value["failed"]
        for completed in value.get("results", ()):
            if completed["status"] == "processed":
                for name in completed["processed"]:
                    pending_serving[name] = context.index["symbols"][name]["sha256"]
        if storage.path_at(root, ".pending.json").exists():
            result["blockers"] = ["pending mapped lineage publication must finish before new work"]
            return result
    if pending_serving:
        from .closed_source_recovery import recover as recover_closed_sources
        from .membership_transfer_recovery import recover as recover_membership_transfers

        with storage.writer_lock(store, accepted_store=context.accept_store()):
            repaired = recover_closed_sources(store, root, context.index, pending_serving)
            if repaired:
                pending_serving = {
                    **pending_serving,
                    **{name: context.index["symbols"][name]["sha256"] for name in repaired},
                }
            repaired_transfers = recover_membership_transfers(
                store, root, context.index, pending_serving, context.select_serving()
            )
        if repaired:
            result["stages"]["closed_source_recovery"] = {"symbols": repaired, "failed": 0}
        if repaired_transfers:
            pending_serving = {
                **pending_serving,
                **{name: context.index["symbols"][name]["sha256"] for name in repaired_transfers},
            }
            result["stages"]["membership_transfer_recovery"] = {"symbols": repaired_transfers, "failed": 0}
    if not read_checks(store)["complete"]:
        raise LineageError("lineage scheduling coverage missing; explicit lineage update is required")
    pending = pending_symbols(store)
    recovery_evidence = None
    if pending:
        # Recovery selects the summary's named inputs and their complete groups.
        # Pass an explicit selection: the default lineage command also selects
        # every durable obligation, including ordinary next-session appends.
        # Never plan a universe against a missing/temporarily pending summary.
        recovery_policy = command_policy(store, end, context=context, retry_blocked=retry_blocked)
        recovery_evidence = EvidenceClient(identity_client)
        callback = (lambda stage, values: progress("recovery_" + stage, values)) if progress else None
        recoverable = [symbol for symbol in pending if recovery_policy.allowed({symbol})]
        if recoverable:
            # The full update needs one catalogue. Accept it before selected
            # recovery so every phase shares the same identity observation.
            recovery_evidence.observe_catalogue()
        value = (
            run_lineage(
                store,
                recoverable,
                identity_client=identity_client,
                pricing_client=pricing_client,
                end_date=end,
                work_policy=recovery_policy,
                evidence_client=recovery_evidence,
                register_discoveries=register,
                context=context,
                progress=callback,
                on_pricing=callback,
            )
            if recoverable
            else {"failed": 0, "results": []}
        )
        published = {
            name
            for completed in value.get("results", ())
            if completed["status"] == "processed"
            for name in completed["processed"]
        }
        published.update(
            name
            for completion in context.group_completions.values()
            for name in completion.get("effects", {}).get("published", {})
        )
        for name in published:
            pending_serving[name] = context.index["symbols"][name]["sha256"]
        recovery_policy.acknowledge()
        result["stages"]["recovery_lineage"] = value
        remaining = pending_symbols(store)
        if remaining:
            return {
                **result,
                "failed": value["failed"],
                "pending_work": universe_state.pending_count(universe_state.read_state(store)),
                "blockers": ["pending lineage must finish before selecting daily update work"],
                "pending_lineage_symbols": remaining,
                "deferred": [
                    {"symbol": symbol, "reason": "affected_group_restricted"}
                    for symbol in remaining
                    if not recovery_policy.allowed({symbol})
                ],
            }
    accepted = universe_plan.boundaries(
        store,
        registry,
        context=context,
        coalesce_late_bars=coalesce_late_bars,
        pending_serving=pending_serving,
        publish_membership_screens=True,
    )
    metadata_before = identity_client.request_count
    if progress:
        progress("catalogue", {"state": "started"})
    evidence = recovery_evidence or EvidenceClient(identity_client)
    # Retain every accepted observation and lookup across recovery. Only the
    # scheduling policy is replaced by the newly accepted work selection.
    evidence.work_policy = None
    evidence.restricted_identifiers.clear()
    observation = evidence.observe_catalogue()
    if progress:
        progress(
            "catalogue",
            {
                "state": "completed",
                "records": len(observation["records"]),
                "http_requests": identity_client.request_count - metadata_before,
            },
        )
    registered.update(accepted["registry"])
    selection = universe_plan.select_work(accepted, observation, evidence, end, retry_blocked=retry_blocked)
    result["plan"] = universe_plan.preview(
        accepted,
        selection,
        observation,
        end,
        metadata_requests=identity_client.request_count - metadata_before,
    )
    # The accepted compact selectors own this scope. New metadata may add a
    # complete dependency group only at its explicit expansion handoff.
    seeds = (
        set(selection["work"])
        | {entry["symbol"] for entry in accepted["summary"]["entries"] if entry["end_exclusive"][:10] <= end}
        | set(accepted["late_bar_repairs"]["sources"])
        | set(accepted["serving_catalogue"]["pending_symbols"])
    )
    storage_symbols = set()
    if progress:
        progress(
            "selected",
            {
                "work": len(selection["work"]),
                "registry_additions": len(selection["registration_additions"]),
                "expected_io": result["plan"]["expected_io"],
            },
        )
    if accepted["summary"] is not None:
        assert_current(store, accepted["summary"]["token"])
    with storage.publication_lock(root):
        storage.assert_index_current(root, accepted["index"])
    committed = universe_state.accept(
        store, observation, selection["registration_additions"], selection["work"], handoff=True
    )
    selection["work"] = committed["work"]
    result["stages"]["registration"] = universe_state.register(store, registry=registry, handoff=True)
    if progress:
        progress("registration", {"state": "completed", **result["stages"]["registration"]})
    registered.update(selection["registration_additions"])
    with universe_state.outcome_batch(
        store, work=ChainMap(selection["work"], accepted["state"]["work"])
    ) as batch:
        for symbol in selection["already_published"]:
            universe_state.record_outcome(
                store,
                symbol,
                status="complete",
                outcome={"published_before_acknowledgement": True},
                batch=batch,
                expected=accepted["state"]["work"][symbol],
            )
    work = selection["work"]
    # Selection has already accepted catalogue facts, restrictions and group
    # membership. Delegate those exact requirements; later stages must not
    # reconstruct them by reading the whole store again.
    policy = WorkPolicy(
        store,
        accepted["index"],
        {
            **{
                s: item
                for s, item in accepted["state"]["work"].items()
                if s not in selection["already_published"]
            },
            **work,
        },
        selection["deferred"],
        end,
        context=context,
        completed_work=accepted["state"]["work"],
    )
    policy.command_failures.extend(
        {"stage": "numerical_completion", **failure}
        for failure in result["stages"].get("numerical_completion", {}).get("failures", ())
    )
    # Reuse the accepted work policy's graph instead of reconstructing the
    # entire membership graph just to enforce its selected storage scope.
    for symbol in seeds:
        if symbol not in storage_symbols:
            storage_symbols.update(policy.graph.closure({symbol}))
    evidence.work_policy = policy
    for symbol, failure in selection["selection_failures"].items():
        policy.fail({symbol}, failure, stage="selection")

    # Existing summary members belong to live check -> correction -> append
    # BEFORE discovery can advance one of their dependencies. Otherwise an
    # empty/new sibling could select them through another acquisition path.
    # The completed maintenance handoff is retained by this operation;
    # later phases check only new members or genuinely changed generations.
    def keeps_summary_membership(symbol):
        item = work.get(symbol, {})
        if item.get("invalidate_pricing"):
            return False
        if not item.get("refresh_metadata"):
            return True
        # Selection already acquired this lookup. Name/exchange changes do
        # not postpone an otherwise eligible source's history approval;
        # inactivity, absence or changed identity must reconcile first.
        current = (item.get("required_lookups", {}).get(symbol) or {}).get("asset") or {}
        return (
            current.get("symbol") == symbol
            and current.get("status") == "active"
            and current.get("class") == "us_equity"
        )

    # Selection already matched these exact pending obligations to completed
    # receipt projections and acknowledged them above. Do not turn the missing
    # workflow acknowledgement into another live comparison on this restart.
    already_published = set(selection["already_published"])
    maintenance_symbols = {
        entry["symbol"]
        for entry in accepted["summary"]["entries"]
        if entry["symbol"] not in already_published and keeps_summary_membership(entry["symbol"])
    }
    return {
        "accepted": accepted,
        "selection": {**selection, "work": policy.work},
        "policy": policy,
        "context": context,
        "evidence": evidence,
        "registered": registered,
        "storage_symbols": storage_symbols,
        "maintenance_symbols": maintenance_symbols,
        "result": result,
    }


def continue_locked(
    store,
    end,
    prepared,
    *,
    pricing_client,
    identity_client,
    registry,
    workers,
    progress,
    metadata_started,
    pricing_started,
):
    """Compose history production and serving for the existing update command."""
    histories = histories_locked(
        store,
        end,
        prepared,
        pricing_client=pricing_client,
        identity_client=identity_client,
        registry=registry,
        workers=workers,
        progress=progress,
        metadata_started=metadata_started,
        pricing_started=pricing_started,
    )
    if histories is None:
        return prepared["result"]
    return serve_locked(store, histories, context=prepared["context"], progress=progress)


def histories_locked(
    store,
    end,
    prepared,
    *,
    pricing_client,
    identity_client,
    registry,
    workers,
    progress,
    metadata_started,
    pricing_started,
):
    """Finish pricing, dependency closure, lineage and history acknowledgements.

    This owner does not evaluate or publish serving. A missing completion
    boundary returns no handoff; completed independent failures remain explicit.
    """
    from .projection import require_complete

    accepted, selection = prepared["accepted"], prepared["selection"]
    policy, context, evidence = prepared["policy"], prepared["context"], prepared["evidence"]
    registered, maintenance_symbols = prepared["registered"], prepared["maintenance_symbols"]
    result, work = prepared["result"], policy.work
    root = store / "end_of_day/lineage"

    if reviews := selection.get("comparison_route_reviews"):
        reviewed = review_routes(store, reviews, accepted["index"], context=context, progress=progress)
        result["stages"]["comparison_route_review"] = reviewed
        for item in reviewed["results"]:
            if item["status"] in {"failed", "waiting_for_pricing"}:
                affected = item.get("affected", [item["symbol"]])
                policy.blocked.update(affected)
                policy.command_failures.append({**item, "stage": "comparison_route_review"})
        if reviewed["failed"] and storage.path_at(root, ".pending.json").exists():
            result["failed"] += reviewed["failed"]
            result["failures"] = [*policy.failures, *policy.command_failures]
            result["error"] = "pending comparison route publication must finish before pricing"
            return None
        published = {name for item in reviewed["results"] for name in item.get("processed", ())}
        if published:
            policy.update_index({name: context.index["symbols"][name] for name in published})

    @traced("registration")
    def register(symbols):
        additions = set(symbols) - registered
        if additions:
            universe_state.register(store, additions, registry=registry)
            registered.update(additions)

    initial_maintenance = update_everything(
        store,
        end,
        pricing_client=pricing_client,
        identity_client=identity_client,
        workers=workers,
        progress=progress,
        evidence_client=evidence,
        register_discoveries=register,
        recover_pending=False,
        work_policy=policy,
        context=context,
        symbols=maintenance_symbols,
    )
    result["stages"]["maintenance"] = initial_maintenance
    acquisition_groups = {}
    summarized = {entry["symbol"] for entry in (context.summary or accepted["summary"])["entries"]}
    for symbol, item in work.items():
        # Missing members accepted only through dependency expansion need
        # group context. There the lineage owner can distinguish an exact
        # auxiliary rejection from a rejected seed or retained history.
        lineage_owned_auxiliary = (
            symbol not in accepted["index"]["symbols"]
            and bool(set(item.get("required_group", ())) - {symbol})
            and auxiliary_work(item)
        )
        target = pricing_target(item)
        projection = policy.index["symbols"].get(symbol, {}).get("projection", {})
        lost_summary_advance = (
            symbol not in summarized
            and item.get("required_history_check")
            and "advance_summary_coverage" in item.get("reasons", ())
            and projection.get("processed_through", target)[:10] < target
        )
        if (
            (item["acquire"] or lost_summary_advance)
            and not lineage_owned_auxiliary
            and policy.allowed({symbol})
        ):
            acquisition_groups.setdefault(target, []).append(symbol)
    pricing = {"results": [], "requests": {}, "failed": 0}
    acquisition_route = None
    if acquisition_groups:
        with storage.publication_lock(root):
            acquisition_index = context.select_index(root)
        acquisition_route = route_selector(root, acquisition_index)
    acquisition_lineage_generations = {
        symbol: entry["sha256"]
        for symbol, entry in (acquisition_index["symbols"] if acquisition_route else {}).items()
        if isinstance(entry.get("sha256"), str) and entry["sha256"]
    }
    for target, symbols in sorted(acquisition_groups.items()):
        value = acquire_selected(
            store,
            symbols,
            target,
            client=pricing_client,
            workers=workers,
            progress=progress,
            invalidate={s for s in symbols if work[s]["invalidate_pricing"]},
            evidence_fingerprints={s: acquisition_fingerprint(work[s]) for s in symbols},
            from_dates={s: work[s].get("pricing_start") for s in symbols},
            context=context.pricing(),
            missing_route=acquisition_route,
            dated_route=dated_route_selector(acquisition_index, work=work),
            lineage_generations=acquisition_lineage_generations,
            group_keys=pricing_group_keys(acquisition_index, symbols),
            continued_correction_advance=policy.continued_correction_advance,
            continued_mapping_advance=policy.continued_mapping_advance,
            on_empty_suffixes=policy.accept_independent_empty_suffixes,
        )
        pricing["results"].extend(value["results"])
        pricing["requests"][target] = value["requests"]
        pricing["failed"] += value["failed"]
    result["stages"]["acquisition"] = pricing
    policy.record_results(pricing, stage="acquisition")
    policy.accept_continued_advances(pricing["results"])
    failed_symbols = {s for s in work if not policy.allowed({s})}
    changed_sources = {
        item["symbol"]: item["source_sha256"]
        for item in pricing["results"]
        if "source_sha256" in item
        and item["source_sha256"] != policy.index["symbols"].get(item["symbol"], {}).get("source_sha256")
    }
    # Ordinary summary advancement owns its check -> append -> lineage
    # handoff below. Do not republish its old span before appending it.
    selected = {
        symbol
        for symbol, item in work.items()
        if symbol not in failed_symbols
        and not (
            symbol in policy.completed_decisions
            and policy.satisfying_entry(symbol, policy.index["symbols"], changed_sources) is not None
        )
        and (
            symbol not in summarized
            or item["acquire"]
            or item["invalidate_pricing"]
            or item["refresh_metadata"]
            or symbol in accepted["checks"]["checks"]
            or {"changed_rules", "retired_uuid_resolution", "legacy_membership_overlap"}.intersection(
                item.get("reasons", ())
            )
        )
    }
    lineage_results = []

    def lineage_phase(name, labels, publications=()):
        callback = (lambda stage, values: progress(name + "_" + stage, values)) if progress else None
        if progress:
            progress(name, {"state": "started", "selected": len(labels), "request_scope": True})
        value = run_lineage(
            store,
            sorted(labels),
            identity_client=identity_client,
            pricing_client=pricing_client,
            evidence_client=evidence,
            end_date=end,
            register_discoveries=register,
            work_policy=policy,
            context=context,
            progress=callback,
            on_pricing=callback,
            pricing_handoff={item["symbol"]: item for item in publications if "source_sha256" in item},
            acknowledge_published_dependencies=name == "discovery_lineage",
        )
        if progress:
            progress(name, {"state": "completed", "failed": value["failed"]})
        lineage_results.append(value)
        result["stages"].setdefault(name, []).append(value)
        return value

    if selected:
        # The policy distinguishes unfinished evidence from an outstanding
        # approval. An unconditional refresh would discard a completed decision.
        lineage_phase("discovery_lineage", selected, pricing["results"])
    result["stages"].setdefault("discovery_lineage", [])
    if not pending_symbols(store):
        checked = refresh_required_history(
            store,
            pricing_client=pricing_client,
            work_policy=policy,
            end_date=end,
            context=context,
            progress=progress,
        )
        result["stages"]["required_history"] = checked
        if checked["checked"]:
            lineage_phase(
                "required_history_lineage",
                [s for s in checked["checked"] if policy.allowed({s})],
                checked["results"],
            )
    # Preserve the established check -> correction -> append sequence.
    maintained = (
        {"complete": False, "failed": 0, "deferred": "pending lineage prevents live history selection"}
        if pending_symbols(store)
        else update_everything(
            store,
            end,
            pricing_client=pricing_client,
            identity_client=identity_client,
            workers=workers,
            progress=progress,
            evidence_client=evidence,
            register_discoveries=register,
            recover_pending=False,
            work_policy=policy,
            late_bar_repairs=accepted["late_bar_repairs"],
            context=context,
            excluded_symbols=selection["already_published"],
        )
    )
    result["stages"]["maintenance_after_discovery"] = maintained

    @traced("completion_boundary")
    def completion_boundary():
        with storage.publication_lock(root):
            if (root / ".pending.json").exists():
                result["failed"] += 1
                result["error"] = "lineage publication remains pending; completed work is not acknowledged"
                return None
            index = context.select_index(root)
            require_complete(index)
            return index, read_checks(store)["checks"]

    boundary = completion_boundary()
    if boundary is None:
        return None
    index, pending = boundary
    # Fresh source-bound approval can complete unchanged published work here.
    # DO NOT route a retry through lineage merely to stamp its workflow ID:
    # that changes every downstream generation despite unchanged data.
    completed = {s: policy.satisfying_entry(s, index["symbols"], pending) for s in policy.work}
    # Keep this coherent result until a publication changes the boundary.
    # DO NOT rerun completion checks once per acknowledgement for reassurance.
    finish = [
        s
        for s, item in policy.work.items()
        if item.get("required_history_check")
        and policy.approved_history_generation(s, index["symbols"].get(s, {})) is not None
        and policy.allowed({s})
        and not completed[s]
    ]
    if finish:
        lineage_phase("approval", finish)
        boundary = completion_boundary()
        if boundary is None:
            return None
        index, pending = boundary
        completed = {s: policy.satisfying_entry(s, index["symbols"], pending) for s in policy.work}
    unfinished = []
    with universe_state.outcome_batch(store, work=policy.work) as batch:
        for symbol, item in policy.work.items():
            if symbol in policy.blocked:
                continue
            entry = completed[symbol]
            if entry:
                universe_state.record_outcome(
                    store,
                    symbol,
                    batch=batch,
                    expected=item,
                    status="complete",
                    outcome={
                        "lineage_generation": entry["sha256"],
                        "source_generation": entry["source_sha256"],
                        "source_rows": entry["projection"]["source_rows"],
                        "unresolved_rows": entry["projection"]["unresolved_rows"],
                    }
                    if symbol in index["symbols"]
                    else {"lineage_generation": entry["sha256"], "outcome": "unavailable_auxiliary_pricing"},
                    attempts=1,
                )
            else:
                unfinished.append(symbol)
    if unfinished:
        policy.fail_unfinished(unfinished, index["symbols"], pending)
    result["failures"] = [*policy.failures, *policy.command_failures]
    result["pending_work"] = universe_state.count_pending(store)
    # Workflow owns failed symbol obligations; command owners record failures
    # without a symbol separately. Stage totals describe these same outcomes.
    result["failed"] = len(result["failures"])
    result["requests"] = {"metadata_http_requests": identity_client.request_count - metadata_started}
    if pricing_started is not None:
        result["requests"]["pricing_http_requests"] = pricing_client.request_count - pricing_started
    return {
        "result": result,
        "history_complete": bool(
            initial_maintenance["complete"]
            and maintained["complete"]
            and not result["failed"]
            and not result["pending_work"]
            and not selection["deferred"]
        ),
    }


def serve_locked(store, histories, *, context, progress=None):
    """Consume completed history results without invoking their producers."""
    from libs.alpaca_serving_catalogue.producer import maintain

    result = histories["result"]
    try:
        serving = maintain(
            store,
            progress=progress,
            context=context,
            selected_index=context.index,
            selected_controls=context.serving,
        )
    except (RuntimeError, OSError, ValueError) as error:
        serving = {"complete": False, "failed": 1, "error": str(error)}
    result["stages"]["serving_catalogue"] = serving
    result["failed"] += serving["failed"]
    result["failures"].extend(
        {"stage": "serving_catalogue", **failure}
        for failure in serving.get("failures", [{"error": serving["error"]}] if "error" in serving else [])
    )
    result["complete"] = histories["history_complete"] and serving["complete"] and not result["failed"]
    result["outcome"] = "complete" if result["complete"] else "completed_with_warnings"
    result["warnings"] = [] if result["complete"] else [dict(item) for item in result["failures"]]
    if not result["complete"] and not result["warnings"]:
        result["warnings"].append(
            {
                "stage": "completion",
                "reason": "required work remains outstanding",
                "pending_work": result["pending_work"],
            }
        )
    if progress:
        progress(
            "completion",
            {
                "complete": result["complete"],
                "pending_work": result["pending_work"],
                "requests": result["requests"],
            },
        )
    return result


def rebuild_universe(store):
    """Initialize intentions explicitly, independently of later lineage construction."""
    store = Path(store).absolute()
    pricing_storage.initialize_store(store)
    with universe_state.update_lock(store):
        return universe_state.rebuild_summary(store)


def reconcile_universe(store, end_date, *, identity_client, registry=DEFAULT_REGISTRY):
    """Accept one observation and register its selected work without acquisition."""
    context = accept_context(store)
    with universe_state.update_lock(store):
        recover_and_accept_correlation_policy(store, context)
        accepted = universe_plan.boundaries(store, registry, context=context)
        observation = observe_catalogue(identity_client)
        evidence = EvidenceClient(identity_client, observation=observation)
        selection = universe_plan.select_work(accepted, observation, evidence, end_date)
        assert_current(store, accepted["summary"]["token"])
        universe_state.accept(store, observation, selection["registration_additions"], selection["work"])
        registration = universe_state.register(store, registry=registry)
        policy = WorkPolicy(
            store,
            accepted["index"],
            selection["work"],
            selection["deferred"],
            end_date,
            context=context,
        )
        for symbol, failure in selection["selection_failures"].items():
            policy.fail({symbol}, failure, stage="selection")
        return {
            "registration": registration,
            "pending_work": len(selection["work"]),
            "catalogue_observed_at_utc": observation["catalogue_observed_at_utc"],
        }

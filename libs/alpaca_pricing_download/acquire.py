"""Bounded initial acquisition using the ordinary downloader's producer checks."""

from dataclasses import replace
from itertools import chain
from pathlib import Path

from libs.common.debug_trace import event, traced

from . import append
from .adaptive import acquire_adjustments
from .append import _cohorts, append_entries
from .context import accept_context
from .contract import (
    ADJUSTMENTS,
    HISTORY_START,
    DownloadError,
    InitialPricingUnavailable,
    digest,
    failure_outcome,
    json_bytes,
    timestamp,
)
from .download import acquisition_asof, download_pricing, request_end, request_start
from .endpoints import EndpointSelection
from .history_tail import publish_legacy_tail
from .http import BarsClient
from .refresh import acquire_full, acquire_retained
from .storage import (
    load_source,
    read_update,
    read_validator,
    recover,
    regular_path,
    ticker_lock,
    trace_source_selection,
)


class MeasuredRequests:
    """Use the ordinary fetch planner while retaining its page accounting."""

    fetch = BarsClient.fetch

    def __init__(self, client, metrics):
        self.client, self.metrics = client, metrics

    def execute_plan(self, plan, *, metrics=None, on_failure=None, on_completed=None):
        options = {"on_failure": on_failure} if on_failure is not None else {}
        if on_completed is not None:
            options["on_completed"] = on_completed
        measured = self.metrics if metrics is None else metrics
        before = dict(measured)
        try:
            return self.client.execute_plan(plan, metrics=measured, **options)
        finally:
            if measured is not self.metrics:
                for key, value in measured.items():
                    if isinstance(value, (int, float)):
                        self.metrics[key] = self.metrics.get(key, 0) + value - before.get(key, 0)


def _endpoint_cohorts(retained):
    """Bound endpoint rows, independently of hypothetical replacement histories."""
    cohort, rows = {}, 0
    for symbol, value in retained.items():
        cost = sum(len(points) for points in (value[1] or {}).values())
        if cohort and (len(cohort) >= append.MAX_SYMBOLS or rows + cost > append.MAX_ROWS):
            yield cohort
            cohort, rows = {}, 0
        cohort[symbol] = value
        rows += cost
    if cohort:
        yield cohort


@traced("pricing_acquisition")
def acquire_selected(
    store,
    symbols,
    end_date,
    *,
    client,
    invalidate=(),
    progress=None,
    workers=3,
    evidence_fingerprints=None,
    from_dates=None,
    context=None,
    select_append_work=False,
    on_suffix_source=None,
    approved_history=None,
    select_partitions=None,
    on_append_work_selected=None,
    on_empty_suffixes=None,
    missing_route=None,
    dated_route=None,
    lineage_generations=None,
    group_keys=None,
    continued_correction_advance=None,
    continued_mapping_advance=None,
):
    """Only selected labels open manifests; completed requests win over acknowledgements."""
    # First/latest all is the sole retained-history acceptance boundary, including
    # dependencies outside the daily summary. Accepted generations acquire only
    # missing sessions; consumers must not replay historical checks.
    store = Path(store).absolute()
    evidence_fingerprints = evidence_fingerprints or {}
    from_dates = from_dates or {}
    lineage_generations = lineage_generations or {}
    end = request_end(end_date)
    symbols = sorted(set(symbols))
    for symbol in symbols:
        request_start(from_dates.get(symbol), end)
    context = accept_context(store, context)
    end_text = end.isoformat().replace("+00:00", "Z")
    needs, selected_generations, results, retained, empty = [], {}, [], {}, []
    append_sources = {}
    endpoint_selections = {}
    retained_partitions = {}
    corrected_appends, observed_empty = {}, set()
    mapping_appends = set()

    def select_endpoints(root, symbol, source):
        accepted = context.endpoint_selections.get(symbol)
        mapping = acquisition_asof(source, end)
        if accepted is not None and accepted.applies(
            store,
            symbol,
            selected_generations[symbol],
            end_text,
            mapping,
            lineage_generation=lineage_generations.get(symbol),
        ):
            accepted = accepted.for_lineage(lineage_generations.get(symbol))
            endpoints = accepted.consume(
                store,
                symbol,
                selected_generations[symbol],
                end_text,
                mapping,
                lineage_generation=lineage_generations.get(symbol),
            )
            endpoint_selections[symbol] = accepted
        else:
            endpoints = read_validator(root, source, published=True) if source else None
            if endpoints is not None and endpoints.tail_all is None:
                publication, endpoints = publish_legacy_tail(
                    root, source, endpoints, source_sha256=selected_generations[symbol]
                )
                source = publication["source"]
                selected_generations[symbol] = publication["source_sha256"]
            endpoint_selections[symbol] = EndpointSelection(
                str(store),
                symbol,
                selected_generations[symbol],
                end_text,
                mapping,
                None if endpoints is None else tuple((name, tuple(rows)) for name, rows in endpoints.items()),
                tail_all=getattr(endpoints, "tail_all", None),
            )
        # Validator acceptance survives later provider failures, including
        # empty baselines. This does not claim an unfinished comparison.
        context.endpoint_selections[symbol] = endpoint_selections[symbol]
        if source is not None and select_partitions is not None:
            retained_partitions.update(select_partitions(store, source=source))
        return source, endpoints

    def retain_append_source(symbol, source, endpoints):
        if endpoints is not None and not any(endpoints.values()):
            empty.append(
                {
                    "symbol": symbol,
                    "asof": source["latest_request"]["asof"],
                    "end_exclusive": source["latest_request"]["end_exclusive"],
                    "last_all": None,
                }
            )
        else:
            retained[symbol] = (source, endpoints)

    for symbol in symbols:
        root = regular_path(store, f"end_of_day/pricing/{symbol}")
        # A selected acquisition may create its own paths. No universe inventory.
        root.mkdir(parents=True, exist_ok=True)
        with ticker_lock(root, exclusive=True, create=True):
            recover(root)
            source = load_source(root, symbol)
            selected_generations[symbol] = digest(json_bytes(source)) if source is not None else None
            trace_source_selection(
                source, selected_generations[symbol], symbol=symbol, reason="acquisition_selection"
            )
            covered = timestamp(source["latest_request"]["end_exclusive"]) if source else None
            stored_start = source.get("history_start", HISTORY_START)[:10] if source else None
            requested_start = from_dates.get(symbol)
            accepted_evidence = (
                symbol in evidence_fingerprints
                and source is not None
                and source.get("acquisition_evidence_sha256") == evidence_fingerprints[symbol]
            )
            if (
                source
                and (requested_start is None or requested_start >= stored_start)
                and (covered > end or covered == end and (symbol not in invalidate or accepted_evidence))
            ):
                # The selected source already satisfies the accepted scope and
                # mapping requirement. A missing workflow acknowledgement must
                # not trigger another download, endpoint probe or publication.
                results.append(
                    {
                        "symbol": symbol,
                        "status": "covered",
                        "already_beyond_target": covered > end,
                        "source_sha256": selected_generations[symbol],
                        "history_start": source.get("history_start", HISTORY_START),
                        "request": source["latest_request"],
                        "pending_update": read_update(root, published=True),
                    }
                )
                continue
            start = (
                min(stored_start, requested_start)
                if stored_start and requested_start
                else requested_start or stored_start or HISTORY_START[:10]
            )
            extending = source is not None and start < stored_start
            if extending and covered > end:
                results.append(
                    {
                        "symbol": symbol,
                        "status": "failed",
                        "outcome": failure_outcome(
                            DownloadError(
                                "required history extension exceeds requested cutoff; retained data unchanged"
                            )
                        ),
                    }
                )
                continue
            retained_mapping = (
                source is not None and not extending and (symbol not in invalidate or accepted_evidence)
            )
            continuation = None
            mapping_advance = (
                continued_mapping_advance(root, source, selected_generations[symbol], end.date().isoformat())
                if retained_mapping and continued_mapping_advance
                else None
            )
            if mapping_advance is not None:
                if mapping_advance.selection is not None:
                    context.endpoint_selections[symbol] = mapping_advance.selection
                mapping_appends.add(symbol)
                if not mapping_advance.observed_empty:
                    append_sources[symbol] = source
                    continue
                continuation = "completed_empty_suffix"
            elif (
                source is not None
                and not extending
                and symbol not in invalidate
                and continued_correction_advance
            ):
                continuation = continued_correction_advance(
                    root, source, selected_generations[symbol], end.date().isoformat()
                )
            if select_append_work and retained_mapping and not continuation:
                # The suffix producer selects whether retained history is needed.
                # Keep validators closed until it returns nonempty or fails.
                append_sources[symbol] = source
                if on_suffix_source is not None:
                    on_suffix_source(symbol, source, selected_generations[symbol])
                continue
            generation = selected_generations[symbol]
            source, endpoints = select_endpoints(root, symbol, source)
            if continuation and selected_generations[symbol] == generation:
                corrected_appends[symbol] = append.SelectedAppendEntry(source, endpoints)
                if continuation == "completed_empty_suffix":
                    observed_empty.add(symbol)
                continue
        if source and not extending and (symbol not in invalidate or accepted_evidence):
            # Retain this coherent selection for batched ordinary endpoint checks.
            # Empty ranges use the existing incremental covered-range path.
            # DO NOT REMOVE WITHOUT USER AUTH!#
            # Empty fast append carries coverage and entity mapping separately.
            retain_append_source(symbol, source, endpoints)
            continue
        needs.append(
            {
                "kind": "bars",
                "why": "initial_or_invalidated_history",
                "symbols": [symbol],
                "adjustments": list(ADJUSTMENTS),
                "asof": acquisition_asof(source, end),
                "ranges": [
                    {
                        "start": start + "T00:00:00Z",
                        "end_exclusive": end_text,
                    }
                ],
            }
        )
    metrics = {}
    # Scope includes the source generation as well as the exact provider request.
    # A later boundary failure must not discard a completed or partial suffix.
    acquired = {
        (symbol, start, stop, asof): state
        for (symbol, generation, start, stop, asof), state in context.suffix_acquisitions.items()
        if selected_generations.get(symbol) == generation
    }
    if append_sources:
        if not callable(getattr(client, "execute_plan", None)):
            raise DownloadError("append work selection requires planned pricing execution")
        selection_needs = [
            {
                "kind": "bars",
                "why": "append_work_selection",
                "symbols": [symbol],
                "adjustments": list(ADJUSTMENTS),
                "asof": acquisition_asof(source, end),
                "ranges": [
                    {
                        "start": source["latest_request"]["end_exclusive"],
                        "end_exclusive": end_text,
                    }
                ],
            }
            for symbol, source in append_sources.items()
        ]
        empty_results = {}

        def accept_selections(completed):
            newly_empty = []
            for value in completed:
                if any(view.rows for view in value.bars):
                    continue
                symbol = value.symbol
                source = append_sources[symbol]
                result = {
                    "symbol": symbol,
                    "status": "not_selected",
                    "mode": "unchanged",
                    "changed": False,
                    "source_sha256": selected_generations[symbol],
                    "history_start": source.get("history_start", HISTORY_START),
                    "request": source["latest_request"],
                    "append_work_selection": {
                        "start": value.start.isoformat(),
                        "end_exclusive": value.end.isoformat(),
                        "asof": value.asof,
                    },
                }
                empty_results[symbol] = result
                newly_empty.append(result)
            if newly_empty and on_empty_suffixes is not None:
                on_empty_suffixes(newly_empty)

        def select_suffixes(needs):
            states, _ = acquire_adjustments(
                needs,
                client,
                metrics=metrics,
                progress=progress,
                merge_ranges=False,
                acquired=acquired,
                retain_states=True,
                group_keys=group_keys,
                on_completed=accept_selections,
            )
            return states

        try:
            states = select_suffixes(selection_needs)
            # The bounded acquisition retry owns only unfinished suffix views.
            # Resolve it before opening validators or selecting historical work.
            retry = []
            for need, state in zip(selection_needs, states, strict=True):
                if state.exact_fallback:
                    select_suffixes([need])
                elif state.failure is not None and state.failure.outcome == "request_failed":
                    retry.append(need)
            if retry:
                select_suffixes(retry)
        finally:
            for (symbol, start, stop, asof), state in acquired.items():
                context.suffix_acquisitions[(symbol, selected_generations[symbol], start, stop, asof)] = state
        selected_work = set()
        for state in states:
            if state.completed is None:
                outcome = state.failure.to_outcome()
                results.append(
                    {
                        "symbol": state.symbol,
                        "status": "blocked" if outcome["outcome"] == "access_denied" else "failed",
                        "stage": "dependency_suffix_selection",
                        "outcome": outcome,
                    }
                )
                continue
            if state.symbol in mapping_appends:
                symbol = state.symbol
                root = regular_path(store, f"end_of_day/pricing/{symbol}")
                source, endpoints = select_endpoints(root, symbol, append_sources[symbol])
                corrected_appends[symbol] = append.SelectedAppendEntry(source, endpoints)
                if symbol in empty_results:
                    observed_empty.add(symbol)
                continue
            if state.symbol not in empty_results:
                selected_work.add(state.symbol)
                event(
                    "pricing_append_work_selection",
                    symbol=state.symbol,
                    selected=True,
                    start=state.start.isoformat(),
                    end_exclusive=state.end.isoformat(),
                )
                continue
            results.append(empty_results[state.symbol])
            event(
                "pricing_append_work_selection",
                symbol=state.symbol,
                selected=False,
                start=state.start.isoformat(),
                end_exclusive=state.end.isoformat(),
            )
        metrics["append_work_candidates"] = len(append_sources)
        metrics["append_work_selected"] = len(selected_work) + len(
            mapping_appends & corrected_appends.keys() & append_sources.keys()
        )
        metrics["append_work_skipped"] = len(empty_results.keys() - mapping_appends)
        if on_append_work_selected is not None:
            on_append_work_selected(selected_work)
        for symbol, source in append_sources.items():
            if symbol not in selected_work:
                continue
            root = regular_path(store, f"end_of_day/pricing/{symbol}")
            with ticker_lock(root, exclusive=True):
                current = load_source(root, symbol)
                generation = digest(json_bytes(current)) if current is not None else None
                if generation != selected_generations[symbol]:
                    results.append(
                        {
                            "symbol": symbol,
                            "status": "failed",
                            "outcome": failure_outcome(
                                DownloadError("source generation changed after append work selection")
                            ),
                        }
                    )
                    continue
                source, endpoints = select_endpoints(root, symbol, source)
                # The suffix may belong to a daily member whose peer needed
                # correction. Its advance already has a first/tail decision.
                # Keep that decision in its owning scope on interrupted retry.
                if approved_history is not None and endpoint_selections[symbol].comparison is None:
                    approved = approved_history(symbol, source, selected_generations[symbol])
                    if approved is not None:
                        decision, route = approved
                        endpoint_selections[symbol] = replace(
                            endpoint_selections[symbol],
                            matched=decision.matched,
                            comparison=decision,
                            comparison_asof=source["latest_request"]["asof"],
                            lineage_generation=route,
                        )
                        event("dependency_history_reused", symbol=symbol, source_generation=generation)
            retain_append_source(symbol, source, endpoints)
    if progress:
        progress(
            "acquisition_selection",
            {
                "state": "started",
                "request_scope": True,
                "selected": len(symbols),
                "reused": sum(r["status"] == "covered" for r in results),
                "initial_or_invalidated": len(needs),
                "retained": len(retained),
                "empty": len(empty),
            },
        )
    ordinary_client = (
        MeasuredRequests(client, metrics) if callable(getattr(client, "execute_plan", None)) else client
    )
    for cohort in _cohorts(needs):
        if progress:
            progress(
                "acquiring",
                {"symbols": len(cohort), "completed": len(results), "selected": len(selected_generations)},
            )
        try:
            consumer, _ = acquire_full(cohort, client, metrics=metrics, progress=progress)
        except (RuntimeError, OSError, ValueError) as error:
            # Action failures travel with their own symbols. A plan-level failure
            # cannot authorize replaying completed actions against another client.
            outcome = failure_outcome(error)
            results.extend(
                {
                    "symbol": need["symbols"][0],
                    "status": "blocked" if outcome["outcome"] == "access_denied" else "failed",
                    "outcome": outcome,
                }
                for need in cohort
            )
            continue
        for need in cohort:
            symbol = need["symbols"][0]
            try:
                value = download_pricing(
                    store,
                    symbol,
                    end_date,
                    client=consumer,
                    refresh_all=symbol in invalidate,
                    from_date=need["ranges"][0]["start"][:10],
                    selected_source_sha256=selected_generations[symbol],
                    endpoint_selection=endpoint_selections[symbol],
                    lineage_generation=lineage_generations.get(symbol),
                    acquisition_evidence_sha256=evidence_fingerprints.get(symbol),
                    context=context,
                )
                results.append({**value, "status": "published"})
            except InitialPricingUnavailable as error:
                results.append({"symbol": symbol, "status": "blocked", "outcome": error.evidence})
            except (RuntimeError, OSError, ValueError) as error:
                outcome = failure_outcome(error)
                results.append(
                    {
                        "symbol": symbol,
                        "status": "blocked" if outcome["outcome"] == "access_denied" else "failed",
                        "outcome": outcome,
                    }
                )
            if progress:
                progress(
                    "pricing",
                    {"completed": len(results), "selected": len(selected_generations), **results[-1]},
                )
        del consumer
    for symbol in sorted(observed_empty):
        try:
            result = append.publish_observed_empty_append(
                store, corrected_appends[symbol], end, selected_generations[symbol], endpoint_selections[symbol]
            )
            marker = "continued_mapping_advance" if symbol in mapping_appends else "continued_correction_advance"
            results.append({**result, marker: True})
        except (RuntimeError, OSError, ValueError) as error:
            results.append({"symbol": symbol, "status": "failed", "outcome": failure_outcome(error)})
    pending_appends = [*empty, *(item for name, item in corrected_appends.items() if name not in observed_empty)]
    if pending_appends:
        extended = append_entries(
            store,
            pending_appends,
            end_date,
            client=client,
            workers=workers,
            progress=progress,
            approved_generations=selected_generations,
            endpoint_selections=endpoint_selections,
            context=context,
            acquired=acquired,
            retained_partitions=retained_partitions,
            group_keys=group_keys,
        )
        for item in extended["results"]:
            if item.get("outcome", {}).get("outcome") == "access_denied":
                item["status"] = "blocked"
            if item["symbol"] in corrected_appends and item.get("source_sha256"):
                marker = (
                    "continued_mapping_advance"
                    if item["symbol"] in mapping_appends
                    else "continued_correction_advance"
                )
                item[marker] = True
            results.append(item)
        metrics["approved_coverage_append" if corrected_appends else "empty_coverage_append"] = extended[
            "requests"
        ]
    for selected in _endpoint_cohorts(retained):
        buffered = {symbol: value for symbol, value in selected.items() if value[1] is not None}
        completed = set()

        def checked(symbol, comparison, lineage_generation, comparison_mappings):
            if endpoint_selections[symbol].comparison is comparison:
                return
            endpoint_selections[symbol] = replace(
                endpoint_selections[symbol],
                matched=comparison.matched,
                comparison=comparison,
                lineage_generation=lineage_generation,
                comparison_mappings=comparison_mappings,
            )
            context.endpoint_selections[symbol] = endpoint_selections[symbol]
            event(
                "retained_history_comparison",
                symbol=symbol,
                source_generation=endpoint_selections[symbol].generation,
                matched=comparison.matched,
                decision=comparison.decision,
                lineage_generation=lineage_generation,
                asof=endpoint_selections[symbol].asof,
                end_exclusive=endpoint_selections[symbol].end,
            )

        try:
            batches = (
                acquire_retained(
                    buffered,
                    end,
                    client=ordinary_client,
                    metrics=metrics,
                    progress=progress,
                    on_checked=checked,
                    approved={
                        symbol: endpoint_selections[symbol].comparison
                        for symbol in buffered
                        if endpoint_selections[symbol].comparison is not None
                    },
                    acquired=acquired,
                    missing_route=missing_route,
                    dated_route=dated_route,
                    source_generations=selected_generations,
                    lineage_generations=lineage_generations,
                    approved_lineage_generations={
                        symbol: endpoint_selections[symbol].lineage_generation for symbol in buffered
                    },
                    group_keys=group_keys,
                )
                if buffered and callable(getattr(client, "execute_plan", None))
                else [(list(buffered), ordinary_client, {})]
            )
            for members, consumer, failures in chain(
                batches, [(selected.keys() - buffered.keys(), ordinary_client, {})]
            ):
                for symbol in members:
                    try:
                        failure, exact_fallback = failures.get(symbol, (None, False))
                        if failure is not None and not exact_fallback:
                            raise failure.exception()
                        value = download_pricing(
                            store,
                            symbol,
                            end_date,
                            # Each completed action remains usable even when a
                            # peer action requires exact transport fallback.
                            client=consumer,
                            selected_source_sha256=selected_generations[symbol],
                            # Exact suffix fallback changes transport only. A
                            # completed comparison remains authoritative; an
                            # endpoint-stage failure already has matched=None.
                            endpoint_selection=endpoint_selections[symbol],
                            lineage_generation=lineage_generations.get(symbol),
                            context=context,
                            retained_partitions=retained_partitions,
                        )
                        results.append({**value, "status": "published"})
                    except (RuntimeError, OSError, ValueError) as error:
                        outcome = failure_outcome(error)
                        results.append(
                            {
                                "symbol": symbol,
                                "status": "blocked" if outcome["outcome"] == "access_denied" else "failed",
                                "outcome": outcome,
                            }
                        )
                    completed.add(symbol)
                    if progress:
                        progress(
                            "pricing",
                            {"completed": len(results), "selected": len(selected_generations), **results[-1]},
                        )
                del consumer
        except (RuntimeError, OSError, ValueError) as error:
            outcome = failure_outcome(error)
            results.extend(
                {
                    "symbol": symbol,
                    "status": "blocked" if outcome["outcome"] == "access_denied" else "failed",
                    "outcome": outcome,
                }
                for symbol in selected.keys() - completed
            )
    result = {
        "results": results,
        "requests": metrics,
        "failed": sum(item["status"] in {"failed", "blocked"} for item in results),
    }
    if progress:
        progress("acquisition_selection", {"state": "completed", "failed": result["failed"]})
    return result

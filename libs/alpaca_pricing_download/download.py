"""Ticker-only acquisition and three-boundary consolidation."""

from __future__ import annotations

from bisect import bisect_left
from contextlib import ExitStack
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from functools import partial
from pathlib import Path, PurePosixPath

from libs.common.debug_trace import event, traced
from libs.common.us_equity_market_session_calendar import (
    MarketCalendarError,
    expected_market_session_coverage,
)

from . import insertions
from .adaptive import AdjustmentAcquisition
from .context import accept_context
from .contract import (
    ADJUSTMENTS,
    HISTORY_START,
    NEW_YORK,
    VALIDATOR_FILE,
    VERSION,
    BarsSymbolUnavailable,
    DownloadError,
    InitialPricingUnavailable,
    build_boundary,
    digest,
    json_bytes,
    month_of,
    symbol_label,
    timestamp,
)
from .correction import ProviderObservationConflict, accept_observations, merge_observations
from .correction import complete as complete_correction
from .correction import completed as completed_correction
from .endpoints import (
    TAIL_SIZE,
    Endpoints,
    EndpointSelection,
    fetch_history,
    history_check_endpoints,
    merge_ranges,
    same_row,
    session_extent,
    validate_comparison_mappings,
    validator_document,
)
from .history_tail import publish_legacy_tail
from .responses import CompletedBars, fetch_rows
from .storage import (
    STORE_DOCUMENT,
    boundary_document,
    boundary_paths,
    load_source,
    publish,
    read_boundary,
    read_document,
    read_update,
    read_validator,
    recover,
    regular_path,
    ticker_lock,
    trace_source_selection,
)

_SOURCE_NOT_SELECTED = object()


def acquisition_asof(source, end):
    """Continue the producer's accepted mapping independently of request coverage."""
    # DO NOT REMOVE WITHOUT USER AUTH!#
    # Ordinary current-label requests continue moving with their cutoff. Only a
    # deliberately historical mapping is pinned; its completed receipt owns it.
    if source is not None:
        request = source["latest_request"]
        if request["asof"] != request["end_exclusive"][:10]:
            return request["asof"]
    return end.date().isoformat()


def established_pricing_rejection(symbol, error):
    failure = DownloadError(f"symbol rejected during an established pricing acquisition: {symbol}")
    failure.__cause__ = error
    return failure


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_date(value: str) -> date:
    try:
        day = date.fromisoformat(value)
        if day.isoformat() != value:
            raise ValueError("noncanonical date")
        return day
    except (TypeError, ValueError) as error:
        raise DownloadError("date must be YYYY-MM-DD") from error


def _session_end_before(day: date) -> datetime:
    try:
        coverage = expected_market_session_coverage(HISTORY_START[:10], day.isoformat())
    except MarketCalendarError as error:
        raise DownloadError(str(error)) from error
    if coverage.last_session_date is None:
        raise DownloadError("no completed exchange session after the historical lower bound")
    end_day = parse_date(coverage.last_session_date) + timedelta(days=1)
    return datetime(end_day.year, end_day.month, end_day.day, tzinfo=timezone.utc)


def request_end(value: str | None, *, now: datetime | None = None) -> datetime:
    """Validate an already selected exclusive boundary without changing accepted work.

    With no boundary, select the latest completed session. New user cutoffs must
    use pricing_session_end; existing intentions and publications retain their
    exact boundaries, including older calendar-range coverage.
    """
    instant = utc_now() if now is None else now
    if instant.tzinfo is None or instant.utcoffset() is None:
        raise DownloadError("update clock must include a timezone")
    today = instant.astimezone(NEW_YORK).date()
    if value is None:
        return _session_end_before(today)
    day = parse_date(value)
    if day > today:
        raise DownloadError(
            "request end cannot include the current or a future New York date; "
            "--through must be before today in America/New_York"
        )
    end = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    if end <= timestamp(HISTORY_START):
        raise DownloadError("request end must be after the historical lower bound")
    return end


def pricing_session_end(through: str | None, *, now: datetime | None = None) -> datetime:
    """Resolve an inclusive user cutoff to its last completed exchange session.

    Resolve before selection, registration or requests. The shared calendar
    covers weekends, holidays and exceptional closures; no weekday guessing.
    The New York completion rule and unknown-calendar rejection still apply.
    """
    if through is None:
        return request_end(None, now=now)
    end = request_end((parse_date(through) + timedelta(days=1)).isoformat(), now=now)
    return _session_end_before(end.date())


def request_start(value: str | None, end: datetime) -> datetime | None:
    """Validate an explicit acquisition start before accepting or executing work."""
    if value is None:
        return None
    start = timestamp(parse_date(value).isoformat() + "T00:00:00Z")
    if not timestamp(HISTORY_START) <= start < end:
        raise DownloadError("from date must be on/after 2016-01-01 and before the exclusive end")
    return start


def _select(views: dict, predicate) -> dict:
    return {
        adjustment: tuple(row for row in views[adjustment] if predicate(month_of(row)))
        for adjustment in ADJUSTMENTS
    }


def _join(left: dict, right: dict) -> dict:
    result = {}
    for adjustment in ADJUSTMENTS:
        rows = left[adjustment] + right[adjustment]
        instants = [timestamp(row[0]) for row in rows]
        if any(first >= second for first, second in zip(instants, instants[1:])):
            raise DownloadError("boundary consolidation would duplicate or reorder observations")
        result[adjustment] = rows
    return result


def _selected_session_views(symbol, acquisitions, selected):
    """Accept complete newly acquired bundles before retained partition assembly."""
    required = {}
    for row in selected.get("raw", ()):
        day = timestamp(row[0]).astimezone(NEW_YORK).date()
        required.setdefault(day, []).append(row)
    if not required or any(len(rows) != 1 for rows in required.values()):
        raise DownloadError(f"{symbol}: selected late observations must be unique by market session")
    views = {name: [] for name in ADJUSTMENTS}
    consumed = set()
    for acquisition in acquisitions:
        if acquisition.symbol != symbol:
            raise DownloadError("selected-session acquisition has a different symbol")
        expected = {
            day: rows[0]
            for day, rows in required.items()
            if acquisition.start <= timestamp(rows[0][0]) < acquisition.end
        }
        if not expected:
            raise DownloadError("selected-session acquisition has no triggering observation")
        expected_days = set(expected)
        if consumed & expected_days:
            raise DownloadError("selected-session acquisitions overlap")
        for name in ADJUSTMENTS:
            by_day = {}
            for row in acquisition.views[name]:
                day = timestamp(row[0]).astimezone(NEW_YORK).date()
                by_day.setdefault(day, []).append(row)
            if set(by_day) != expected_days or any(len(rows) != 1 for rows in by_day.values()):
                raise DownloadError(
                    f"{symbol}: selected-session {name} acquisition is incomplete or exceeds its scope"
                )
        accept_observations(symbol, acquisition.views, {"raw": tuple(expected.values())})
        consumed.update(expected_days)
        for name in ADJUSTMENTS:
            views[name].extend(acquisition.views[name])
    if consumed != set(required):
        raise DownloadError("selected-session acquisitions do not cover every triggering observation")
    return {name: tuple(sorted(rows, key=lambda row: timestamp(row[0]))) for name, rows in views.items()}


def _merge_selected_partition(symbol, retained, additions):
    """Construct a selected partition; accepted rows supply data, not new checks."""
    merged, added, inserted, positions = {}, set(), {}, {}
    for name in ADJUSTMENTS:
        rows = retained[name]
        fresh, assembled, pairs = [], [], []
        retained_start = 0
        for row in additions[name]:
            day = insertions.session(row)
            index = bisect_left(rows, day, lo=retained_start, key=insertions.session)
            if index < len(rows) and insertions.session(rows[index]) == day:
                if not same_row(rows[index], row):
                    raise DownloadError(f"{symbol}: selected-session acquisition conflicts with retained {name}")
                continue
            assembled.extend(rows[retained_start:index])
            assembled.append(row)
            pairs.append([len(assembled), day.isoformat()])
            retained_start = index
            fresh.append(row)
            added.add(day)
        merged[name] = (*assembled, *rows[retained_start:]) if fresh else rows
        inserted[name] = tuple(fresh)
        positions[name] = pairs
    return merged, added, inserted, positions


def _inserted_endpoints(endpoints, additions):
    """Extend the accepted first/last and bounded tail facts with new rows only."""
    if endpoints.tail_all is None:
        raise DownloadError("selected-session publication requires the producer comparison tail")
    result = {}
    for name in ADJUSTMENTS:
        candidates = (*endpoints[name], *additions[name])
        if not candidates:
            result[name] = ()
            continue
        first = min(candidates, key=lambda row: timestamp(row[0]))
        last = max(candidates, key=lambda row: timestamp(row[0]))
        result[name] = (first,) if first == last else (first, last)
    tail = {timestamp(row[0]): row for row in endpoints.tail_all}
    tail.update((timestamp(row[0]), row) for row in additions["all"])
    return Endpoints(result, tail_all=tuple(tail[key] for key in sorted(tail)[-TAIL_SIZE:]))


def _endpoint_window(row, asof, *, cutoff=None):
    from .endpoints import session_window

    # DO NOT REMOVE WITHOUT USER AUTH!#
    # Mapping asof chooses an entity, not the end of its observations. A retired
    # label can map a request containing sessions later than that mapping date.
    # The accepted observation cutoff still bounds every request, including a
    # truncated final New York session. It is independent of entity mapping.
    return session_window(row, cutoff=cutoff)


def _endpoints_match(
    client, symbol: str, endpoints: dict, asof: str, *, cutoff=None, require_present=False
) -> bool:
    matched = True
    for adjustment, stored in endpoints.items():
        for expected in stored:
            start, end = _endpoint_window(expected, asof, cutoff=cutoff)
            actual = fetch_rows(client, symbol, adjustment, start, end, asof=asof)
            if require_present and len(actual) != 1:
                raise DownloadError(f"{symbol}: retained {adjustment} endpoint missing or ambiguous")
            # Compare exact values, not incidental JSON number or timezone spelling.
            same = len(actual) == 1 and same_row(actual[0], expected)
            matched = matched and same
    return matched


def _manifest_extent(root: Path, source: dict) -> dict | None:
    """Legacy forced replacement needs only trustworthy receipt dates, not old prices."""
    days = []
    for kind, reference in source["boundaries"].items():
        for entry in boundary_document(root, reference, source["symbol"], kind)["adjustments"]:
            if entry["rows"]:
                days.extend(
                    timestamp(entry[key]).astimezone(NEW_YORK).date().isoformat() for key in ("first", "last")
                )
    return {"from": min(days), "to": max(days)} if days else None


def _incremental_endpoints(endpoints: dict, views: dict, start: datetime) -> dict:
    result = {}
    for name in ADJUSTMENTS:
        old, new = endpoints[name], views[name]
        if not new:
            result[name] = old
        else:
            first = old[0] if old and timestamp(old[0][0]) < start else new[0]
            result[name] = (first,) if first == new[-1] else (first, new[-1])
    tail = endpoints.tail_all
    if tail is None:
        raise DownloadError("incremental publication requires the producer comparison tail")
    return Endpoints(
        result, tail_all=(tuple(row for row in tail if timestamp(row[0]) < start) + views["all"])[-TAIL_SIZE:]
    )


def append_reader(documents, retained_partitions):
    """Lend the exact selected partition and its publication document under the current lock."""

    def read(root, source, kind):
        boundary = source["boundaries"][kind]
        key = str(root), kind, boundary["sha256"]
        held = retained_partitions.get(key)
        if held is None:
            return read_boundary(root, source, kind, documents=documents)
        views, document = held
        documents[boundary["manifest"]] = document
        event("append_partition_reuse", symbol=source["symbol"], boundary=kind, boundary_sha256=key[-1])
        return dict(views)

    return read if retained_partitions else partial(read_boundary, documents=documents)


def updated_boundaries(root, previous, anchor, views, *, full_history=False, read=None):
    """Consolidate acquired month coverage; only rollover reads older boundaries."""
    read = read_boundary if read is None else read
    year_start = anchor[:4] + "-01"
    changed_views = {}
    if full_history:
        # Acquisition supplies a complete replacement. The publication owner can
        # retain identical effective observations using recorded logical digests.
        changed_views["completed_years"] = _select(views, lambda month: month < year_start)
        changed_views["current_year"] = _select(views, lambda month: month >= year_start)
    else:
        if anchor != previous["anchor_month"]:
            # Supplied final month values replace the year snapshot's older overlap.
            year = read(root, previous, "current_year")
            prefix = _select(year, lambda month: month < previous["anchor_month"])
            consolidated = _join(prefix, views)
            changed_views["current_year"] = _select(consolidated, lambda month: month >= year_start)
            if anchor[:4] != previous["anchor_month"][:4]:
                completed = read(root, previous, "completed_years")
                newly_completed = _select(consolidated, lambda month: month < year_start)
                changed_views["completed_years"] = _join(completed, newly_completed)
    changed_views["current_month"] = _select(views, lambda month: month == anchor)
    return changed_views


def incremental_boundaries(root, previous, anchor, views, *, correction=None, session=None, read=None):
    """Assemble correction and append together, opening each needed partition once."""
    read = read_boundary if read is None else read
    held = {}

    def selected(_root, _source, kind):
        if kind not in held:
            held[kind] = read(_root, _source, kind)
        return held[kind]

    corrected_kind = None
    if correction is not None:
        instant = timestamp(session)
        month = month_of((session,))
        corrected_kind = (
            "current_month"
            if month == previous["anchor_month"]
            else "current_year"
            if month[:4] == previous["anchor_month"][:4]
            else "completed_years"
        )
        old = selected(root, previous, corrected_kind)
        replaced = {}
        for name in ADJUSTMENTS:
            replacement = correction[name]
            if (
                len(replacement) != 1
                or timestamp(replacement[0][0]).astimezone(NEW_YORK).date()
                != instant.astimezone(NEW_YORK).date()
            ):
                raise DownloadError("latest-session correction requires one observation per adjustment")
            found = False
            result = []
            for row in old[name]:
                if timestamp(row[0]) == instant:
                    result.append(replacement[0])
                    found = True
                else:
                    result.append(row)
            if not found:
                raise DownloadError("selected correction session is absent from its published partition")
            replaced[name] = tuple(result)
        held[corrected_kind] = replaced
    nonempty = any(views.values())
    rollover = anchor != previous["anchor_month"]
    if nonempty or rollover or corrected_kind == "current_month":
        combined = _join(selected(root, previous, "current_month"), views)
        changed = updated_boundaries(root, previous, anchor, combined, read=selected)
    else:
        changed = {}
    if corrected_kind is not None and corrected_kind not in changed:
        changed[corrected_kind] = held[corrected_kind]
    return changed


@traced("pricing_prepare_publication")
def publish_acquired(
    root,
    previous,
    symbol,
    anchor,
    request,
    history_start,
    selected_endpoints,
    changed_views,
    update,
    *,
    repair_payloads=False,
    on_check=None,
    acquisition_evidence_sha256=None,
    history_correction_id=None,
    history_correction_scope=None,
    old_documents=None,
    adjustment_acquisition=None,
    adjustment_acquisitions=None,
    observation_conflict=None,
    observation_conflict_resolver=None,
    session_correction=None,
    preserve_correction=True,
    previous_source_sha256=None,
    inserted_positions=None,
    activity_views=None,
    full_activity=False,
    replacement=True,
    comparison_mappings=None,
):
    """Publish through the original recovery, notice and summary transaction."""
    from .activity import validate_activity
    from .changes import change_history, equal_effective_replacement

    if previous is not None and previous_source_sha256 is None:
        previous_source_sha256 = digest(json_bytes(previous))
    paths = boundary_paths(anchor)
    old_documents = {} if old_documents is None else old_documents
    validated_all = set(changed_views) == set(paths)
    if activity_views is None:
        activity_views, full_activity = changed_views.values(), validated_all
    for content in activity_views:
        validate_activity(content)
    equal_replacement = False
    if replacement and previous is not None and previous["anchor_month"] == anchor and validated_all:
        old = {}
        for kind, reference in previous["boundaries"].items():
            relative = reference["manifest"]
            if relative not in old_documents:
                old_documents[relative] = boundary_document(root, reference, symbol, kind)
            old[kind] = old_documents[relative]
        equal_replacement = equal_effective_replacement(previous, anchor, changed_views, old)
        if equal_replacement:
            update = None
            if not repair_payloads:
                changed_views = {}
    observation_resolution = None
    if observation_conflict is not None:
        evidence = observation_conflict.evidence
        if not equal_replacement and observation_conflict_resolver is not None:
            observation_resolution = observation_conflict_resolver(observation_conflict)
        elif not (
            equal_replacement and getattr(observation_conflict, "confirmed_observations", None) is not None
        ):
            raise observation_conflict
        event(
            "pricing_observation_resolved",
            symbol=symbol,
            disposition="newer_exact_session_observation_supports_replacement"
            if observation_resolution
            else "exact_full_range_matches_retained_generation",
            source_generation=previous_source_sha256,
            session=evidence["session"],
            conflicting_observations=len(observation_conflict.context_conflicts),
        )
    references = dict(previous["boundaries"]) if previous is not None else {}
    documents = {}
    payloads = {}
    # New partitions are validated at this producer. Retained boundary
    # references remain authoritative; DO NOT reopen them to extend this check.
    for kind, content in changed_views.items():
        document, files = build_boundary(symbol, kind, anchor, content, request)
        relative = paths[kind]
        documents[relative] = document
        parent = PurePosixPath(relative).parent
        payloads.update((str(parent / filename), data) for filename, data in files.items())
        references[kind] = {"manifest": relative, "sha256": digest(json_bytes(document))}
    validator = validator_document(symbol, selected_endpoints)
    documents[VALIDATOR_FILE] = validator
    source = {
        "schema_version": VERSION,
        "boundary": "alpaca_standalone_pricing_source",
        "symbol": symbol,
        "anchor_month": anchor,
        "latest_request": request,
        "history_start": history_start.isoformat().replace("+00:00", "Z"),
        "validator": {"file": VALIDATOR_FILE, "sha256": digest(json_bytes(validator))},
        "boundaries": references,
        "history_changes": change_history(previous, update, previous_source_sha256=previous_source_sha256),
        # DO NOT REMOVE WITHOUT USER AUTH!#
        # New observations passed the activity contract. Assembly retains the
        # old guarantee without checking accepted rows again; only a complete
        # new history can establish it for otherwise unvalidated retained data.
        "activity_consistent": bool((previous or {}).get("activity_consistent")) or full_activity,
    }
    if not replacement:
        if comparison_mappings is None:
            comparison_mappings = (previous or {}).get("comparison_mappings")
        elif comparison_mappings:
            validate_comparison_mappings(comparison_mappings, request["asof"])
        if comparison_mappings:
            source["comparison_mappings"] = [list(row) for row in comparison_mappings]
    insertion_history = insertions.publication(
        previous,
        previous_source_sha256,
        request,
        anchor,
        changed_views,
        update,
        inserted=inserted_positions,
        replacement=replacement,
    )
    if insertion_history:
        source["session_insertions"] = insertion_history
    if observation_resolution is not None:
        source["history_correction_observation_resolution"] = observation_resolution
    elif preserve_correction and (previous or {}).get("history_correction_observation_resolution"):
        source["history_correction_observation_resolution"] = previous[
            "history_correction_observation_resolution"
        ]
    if adjustment_acquisitions is not None:
        source["latest_adjustment_acquisition"] = {
            "policy": "exact_selected_sessions_v1",
            "ranges": [value.proof for value in adjustment_acquisitions],
        }
    elif adjustment_acquisition is not None:
        source["latest_adjustment_acquisition"] = adjustment_acquisition.proof
    elif previous is not None and "latest_adjustment_acquisition" in previous:
        source["latest_adjustment_acquisition"] = previous["latest_adjustment_acquisition"]
    if session_correction is not None:
        source["latest_session_correction"] = session_correction
    elif preserve_correction and previous is not None and previous.get("latest_session_correction"):
        source["latest_session_correction"] = previous["latest_session_correction"]
    evidence = acquisition_evidence_sha256 or (previous or {}).get("acquisition_evidence_sha256")
    if evidence is not None:
        if len(evidence) != 64 or any(c not in "0123456789abcdef" for c in evidence):
            raise DownloadError("invalid acquisition evidence fingerprint")
        source["acquisition_evidence_sha256"] = evidence
    correction = history_correction_id or (previous or {}).get("history_correction_id")
    if correction is not None:
        source["history_correction_id"] = correction
        scope = (
            history_correction_scope
            if history_correction_id
            else (previous or {}).get("history_correction_scope")
        )
        if scope is not None:
            source["history_correction_scope"] = scope
    identical_generation = None
    ancestry = {"history_changes", "session_insertions"}
    if previous is not None and {key: value for key, value in source.items() if key not in ancestry} == {
        key: value for key, value in previous.items() if key not in ancestry
    }:
        # Identical selected output is already complete. A repeated acquisition
        # notice must not manufacture a new generation solely for its ancestry.
        source = previous
        identical_generation = previous_source_sha256
    if (
        history_correction_id
        and previous is not None
        and update is None
        and not changed_views
        and not repair_payloads
    ):
        # Equal acquired prices, identical coverage/mapping and identity evidence.
        # Attempt IDs and acquisition provenance belong to correction completion,
        # not to the published data identity. Preserve the accepted source intact.
        ignored = {
            *ancestry,
            "history_correction_id",
            "history_correction_scope",
            "latest_adjustment_acquisition",
            "latest_session_correction",
        }
        comparable = {k: v for k, v in source.items() if k not in ignored}
        # latest_request.start records the last acquisition slice, not retained
        # coverage (history_start). Replacing the same span after an append must
        # not manufacture a generation just because this request began earlier.
        comparable["latest_request"] = {**source["latest_request"], "start": previous["latest_request"]["start"]}
        if comparable == {k: v for k, v in previous.items() if k not in ignored}:
            completion = complete_correction(root, history_correction_id, previous_source_sha256)
            event(
                "pricing_correction_completed",
                symbol=symbol,
                source_generation=previous_source_sha256,
                publication_changed=False,
            )
            return {
                "changed": False,
                "files_written": 1,
                "source": previous,
                "source_sha256": previous_source_sha256,
                "endpoints": selected_endpoints,
                "pending_update": read_update(root, published=True),
                "correction_completion": completion,
                "updated_boundaries": [],
            }
    handoff = {}
    written = publish(
        root,
        previous,
        source,
        documents,
        payloads,
        update=update,
        repair_payloads=repair_payloads,
        on_check=on_check,
        endpoints=selected_endpoints,
        old_documents=old_documents,
        handoff=handoff,
        previous_source_sha256=previous_source_sha256,
        source_sha256=identical_generation,
    )
    # Publication has completed before returning these accepted outputs.
    # Consumers must use the source/endpoints/notice handoff, not reload or
    # re-authenticate the files the publisher just selected.
    source_generation = handoff["source_sha256"]
    event(
        "pricing_publication",
        symbol=symbol,
        previous_generation=previous_source_sha256,
        source_generation=source_generation,
        publication_changed=previous_source_sha256 != source_generation,
        prices_changed=update is not None,
        files_written=written,
    )
    trace_source_selection(source, source_generation, symbol=symbol, reason="publication_completed")
    return {
        "changed": update is not None,
        "files_written": written,
        "source": source,
        "source_sha256": source_generation,
        "endpoints": selected_endpoints,
        "pending_update": handoff["pending_update"],
        "updated_boundaries": [
            kind
            for kind in changed_views
            if repair_payloads or previous is None or references[kind] != previous["boundaries"].get(kind)
        ],
    }


@traced("pricing_selected_session_correction")
def publish_selected_session_correction(
    store,
    symbol,
    acquisitions,
    selected_observations,
    *,
    expected_source_sha256,
    history_correction_id,
    on_check=None,
):
    """Merge fully acquired rows for only the positively selected sessions."""
    symbol = symbol_label(symbol)
    store = Path(store).absolute()
    root = regular_path(store, f"end_of_day/pricing/{symbol}", published=True)
    with ticker_lock(root, exclusive=True):
        recovered = recover(root, on_check=on_check)
        previous = load_source(root, symbol)
        current_sha256 = digest(json_bytes(previous)) if previous is not None else None
        trace_source_selection(previous, current_sha256, symbol=symbol, reason="selected_session_execution")
        event(
            "pricing_generation_check",
            symbol=symbol,
            selected_generation=expected_source_sha256,
            source_generation=current_sha256,
            applicable=current_sha256 == expected_source_sha256,
            correction_scope="selected_sessions",
        )
        if previous is None or current_sha256 != expected_source_sha256:
            raise DownloadError("pricing source changed after selected-session acquisition")
        if history_correction_id is not None and previous.get("history_correction_id") == history_correction_id:
            return {
                "symbol": symbol,
                "status": "replaced",
                "mode": "selected_sessions",
                "consistency_check": "completed_correction",
                "completed_scope": "selected_sessions",
                "updated_boundaries": [],
                "files_written": 0,
                "source_sha256": current_sha256,
                "recovered": recovered,
                "requests": 0,
                "changed": False,
                "history_start": previous.get("history_start", HISTORY_START),
                "request": previous["latest_request"],
                "pending_update": read_update(root, published=True),
            }
        if any(value.asof != previous["latest_request"]["asof"] for value in acquisitions):
            raise DownloadError("selected-session acquisition has a different mapping")
        additions = _selected_session_views(symbol, acquisitions, selected_observations)
        endpoints = read_validator(root, previous, published=True)
        if endpoints is None or endpoints.tail_all is None:
            raise DownloadError("selected-session publication requires its completed comparison boundary")
        documents, changed_views, positions = {}, {}, {}
        added, inserted = set(), {name: [] for name in ADJUSTMENTS}
        anchor = previous["anchor_month"]

        by_kind = {}
        for name, rows in additions.items():
            for row in rows:
                kind = insertions.partition(month_of(row), anchor)
                by_kind.setdefault(kind, {view: [] for view in ADJUSTMENTS})[name].append(row)
        for kind, selected in by_kind.items():
            retained = read_boundary(root, previous, kind, documents=documents)
            merged, new_days, fresh, pairs = _merge_selected_partition(symbol, retained, selected)
            if new_days:
                positions[kind] = pairs
                changed_views[kind] = merged
                added.update(new_days)
                for name in ADJUSTMENTS:
                    inserted[name].extend(fresh[name])
        if not added:
            raise DownloadError("selected-session correction added no observations")
        selected_endpoints = _inserted_endpoints(endpoints, inserted)
        update = {"from": min(added).isoformat(), "to": max(added).isoformat()}
        written = publish_acquired(
            root,
            previous,
            symbol,
            previous["anchor_month"],
            previous["latest_request"],
            timestamp(previous.get("history_start", HISTORY_START)),
            selected_endpoints,
            changed_views,
            update,
            on_check=on_check,
            history_correction_id=history_correction_id,
            history_correction_scope="selected_sessions",
            old_documents=documents,
            adjustment_acquisitions=acquisitions,
            preserve_correction=False,
            previous_source_sha256=current_sha256,
            inserted_positions=positions,
            activity_views=(additions,),
            replacement=False,
        )
        event(
            "pricing_selected_session_outcome",
            symbol=symbol,
            selected_sessions=len(
                {timestamp(row[0]).astimezone(NEW_YORK).date() for row in selected_observations.get("raw", ())}
            ),
            previous_generation=current_sha256,
            source_generation=written["source_sha256"],
            generation_changed=current_sha256 != written["source_sha256"],
            updated_boundaries=written["updated_boundaries"],
        )
        return {
            "symbol": symbol,
            "mode": "selected_sessions",
            "consistency_check": "selected_observations",
            "completed_scope": "selected_sessions",
            "previous_source_sha256": current_sha256,
            "retained_history_unchanged": True,
            "updated_boundaries": written["updated_boundaries"],
            "files_written": written["files_written"],
            "source_sha256": written["source_sha256"],
            "recovered": recovered,
            "restarted": False,
            "has_data": any(selected_endpoints.values()),
            "adjustment_acquisition": [value.proof for value in acquisitions],
            "changed": written["changed"],
            "history_start": written["source"]["history_start"],
            "request": written["source"]["latest_request"],
            "pending_update": written["pending_update"],
            **{
                key: written["source"][key]
                for key in ("latest_session_correction", "history_changes")
                if key in written["source"]
            },
        }


def completed_correction_result(source, generation, *, completion, pending_update, recovered=False):
    """Carry the already selected pricing publication through correction recovery."""
    return {
        "symbol": source["symbol"],
        "anchor_month": source["anchor_month"],
        "request": source["latest_request"],
        "mode": "unchanged",
        "consistency_check": "completed_correction",
        "completed_scope": "full_history"
        if completion
        else source.get("history_correction_scope", "full_history"),
        "updated_boundaries": [],
        "files_written": 0,
        "source_sha256": generation,
        "recovered": recovered,
        "requests": 0,
        "changed": False,
        "correction_completion": completion,
        "history_start": source.get("history_start", HISTORY_START),
        "pending_update": pending_update,
        **{key: source[key] for key in ("latest_session_correction", "history_changes") if key in source},
    }


@traced("pricing_download")
def download_pricing(
    store: Path | str,
    symbol: str,
    end_date: str | None,
    *,
    client,
    refresh_all: bool = False,
    repair_payloads: bool = False,
    from_date: str | None = None,
    on_check=None,
    expected_source_sha256: str | None = None,
    selected_source_sha256=_SOURCE_NOT_SELECTED,
    endpoint_selection=None,
    retained_partitions=None,
    lineage_generation: str | None = None,
    acquisition_evidence_sha256: str | None = None,
    history_correction_id: str | None = None,
    correction_observations=None,
    correction_evidence_complete=False,
    correction_cause=None,
    correction_completion=None,
    mapping_asof: str | None = None,
    mapping_acquisition=None,
    on_mapping_progress=None,
    context=None,
) -> dict:
    """Acquire under the ticker lock, optionally bound to a prefetch selection.

    A selected digest binds buffered acquisition to that source; explicit None
    binds it to absence. The separate refresh expectation also preserves the
    complete original request span. History refresh trusts recorded payload
    digests; only explicit payload repair forces identical output to be rewritten.
    """
    symbol = symbol_label(symbol)
    end = request_end(end_date)
    requested_start = request_start(from_date, end)
    end_text = end.isoformat().replace("+00:00", "Z")
    # With an exclusive midnight, the first of a month still completes the prior month.
    anchor = (end - timedelta(days=1)).strftime("%Y-%m")
    store = Path(store).absolute()
    context = accept_context(store, context)
    root = regular_path(store, f"end_of_day/pricing/{symbol}", published=True)
    with ExitStack() as locks:
        try:
            locks.enter_context(ticker_lock(root, exclusive=True))
        except FileNotFoundError:
            # Only acquisition of a new ticker creates and validates its paths.
            regular_path(store, "end_of_day/pricing").mkdir(parents=True, exist_ok=True)
            regular_path(store, f"end_of_day/pricing/{symbol}").mkdir(exist_ok=True)
            locks.enter_context(ticker_lock(root, exclusive=True, create=True))
        recovered = recover(root, on_check=on_check)
        previous = load_source(root, symbol)
        current_sha256 = digest(json_bytes(previous)) if previous is not None else None
        if (
            history_correction_id
            and previous is not None
            and previous.get("history_correction_id") != history_correction_id
        ):
            if correction_completion is None:
                correction_completion = completed_correction(root, history_correction_id, current_sha256)
            elif correction_completion and (
                correction_completion.get("correction_id"),
                correction_completion.get("source_sha256"),
            ) != (history_correction_id, current_sha256):
                raise DownloadError("correction completion generation changed; reselect before retrying")
        if (
            history_correction_id is not None
            and previous is not None
            and (previous.get("history_correction_id") == history_correction_id or correction_completion)
        ):
            # The publication journal already completed this exact durable
            # obligation. Recovery cannot turn lost acknowledgement into new
            # comparison/acquisition work against the superseded generation.
            return completed_correction_result(
                previous,
                current_sha256,
                completion=correction_completion,
                pending_update=read_update(root, published=True),
                recovered=recovered,
            )
        # DO NOT REMOVE WITHOUT USER AUTH!#
        # Preserve an explicitly established entity mapping across retries and
        # cutoff extensions. Advancing time must not silently turn a retired
        # mapped request back into Alpaca's symbol-only fallback.
        asof = mapping_asof or acquisition_asof(previous, end)
        parse_date(asof)
        if mapping_asof is not None and not refresh_all:
            raise DownloadError("changing a pricing mapping requires complete replacement")
        # Acquisition may have run outside this lock. Its selected generation
        # (including explicit absence) must still be current before publication;
        # matching endpoints alone do not establish that concurrency guarantee.
        if selected_source_sha256 is not _SOURCE_NOT_SELECTED:
            trace_source_selection(previous, current_sha256, symbol=symbol, reason="acquisition_execution")
            event(
                "pricing_generation_check",
                symbol=symbol,
                selected_generation=selected_source_sha256,
                source_generation=current_sha256,
                applicable=current_sha256 == selected_source_sha256,
                asof=asof,
                end_exclusive=end_text,
            )
            if current_sha256 != selected_source_sha256:
                raise DownloadError(
                    "pricing source changed after acquisition selection; reselect before retrying"
                )
        if endpoint_selection is None and symbol in context.endpoint_selections:
            accepted = context.endpoint_selections[symbol]
            if accepted.applies(
                store,
                symbol,
                current_sha256,
                end_text,
                asof,
                lineage_generation=lineage_generation,
            ):
                endpoint_selection = accepted
        accepted_endpoints = None
        if endpoint_selection is not None:
            endpoint_selection = endpoint_selection.for_lineage(lineage_generation)
            accepted_endpoints = endpoint_selection.consume(
                store,
                symbol,
                current_sha256,
                end_text,
                asof,
                lineage_generation=lineage_generation,
            )
        if previous is None and any(path.name != ".download.lock" for path in root.iterdir()):
            raise DownloadError("ticker directory contains unowned files; refusing acquisition")
        if previous is not None:
            previous_end = timestamp(previous["latest_request"]["end_exclusive"])
            if end < previous_end:
                raise DownloadError("request end cannot move backwards, including during full refresh")
        stored_start = timestamp(previous.get("history_start", HISTORY_START)) if previous is not None else None
        history_start = requested_start or stored_start or timestamp(HISTORY_START)
        if mapping_acquisition is not None:
            from .mapping import MappingAcquisition

            if (
                not isinstance(mapping_acquisition, MappingAcquisition)
                or not refresh_all
                or mapping_asof is None
            ):
                raise DownloadError("completed mapping acquisition requires its selected full replacement")
            mapping_acquisition.require_binding(store, symbol, current_sha256, history_start, end, asof)
            if not mapping_acquisition.available:
                raise DownloadError("unavailable mapped prefix cannot authorize pricing replacement")
        if expected_source_sha256 is not None:
            trace_source_selection(previous, current_sha256, symbol=symbol, reason="replacement_execution")
            event(
                "pricing_generation_check",
                symbol=symbol,
                store=str(store),
                selected_generation=expected_source_sha256,
                source_generation=current_sha256,
                applicable=current_sha256 == expected_source_sha256,
                asof=asof,
                end_exclusive=end_text,
            )
            if previous is None or current_sha256 != expected_source_sha256:
                raise DownloadError("pricing source changed after refresh planning; repeat the live check")
            if (
                not refresh_all
                or history_start != stored_start
                or end != previous_end
                or previous["latest_request"]["asof"] != asof
            ):
                raise DownloadError("planned replacement must preserve the stored start, end and asof")
        selected_correction = (
            endpoint_selection is not None
            and endpoint_selection.comparison is not None
            and endpoint_selection.comparison.decision == "latest_session"
        )
        if (
            history_correction_id is not None
            and previous is not None
            and endpoint_selection is not None
            and endpoint_selection.comparison is not None
            and endpoint_selection.comparison.matched
        ):
            # A scoped obligation was superseded by another completed pricing
            # generation. Its applicable fresh comparison accepts these prices;
            # only the durable acknowledgement remains to publish.
            if end != previous_end or history_start != stored_start:
                raise DownloadError("unchanged correction acknowledgement must preserve selected coverage")
            written = publish_acquired(
                root,
                previous,
                symbol,
                previous["anchor_month"],
                previous["latest_request"],
                stored_start,
                accepted_endpoints,
                {},
                None,
                history_correction_id=history_correction_id,
                previous_source_sha256=current_sha256,
            )
            return {
                "symbol": symbol,
                "anchor_month": previous["anchor_month"],
                "request": previous["latest_request"],
                "mode": "unchanged",
                "consistency_check": "matched",
                "updated_boundaries": [],
                "files_written": written["files_written"],
                "source_sha256": written["source_sha256"],
                "recovered": recovered,
                "requests": 0,
                "changed": False,
                "history_start": previous["history_start"],
                "pending_update": written["pending_update"],
                "correction_completion": written.get("correction_completion"),
                **{
                    key: written["source"][key]
                    for key in ("latest_session_correction", "history_changes")
                    if key in written["source"]
                },
            }
        if (
            previous is not None
            and end == previous_end
            and history_start == stored_start
            and not refresh_all
            and not selected_correction
        ):
            # The completed request boundary is authoritative, even for an empty
            # response or a weekend. Advance the boundary (or force) to probe again.
            return {
                "symbol": symbol,
                "anchor_month": previous["anchor_month"],
                "request": previous["latest_request"],
                "mode": "unchanged",
                "consistency_check": "not_required",
                "updated_boundaries": [],
                "files_written": 0,
                "source_sha256": current_sha256,
                "recovered": recovered,
                "requests": 0,
                "changed": False,
                "history_start": previous.get("history_start", HISTORY_START),
                "pending_update": read_update(root, published=True),
            }
        endpoints = (
            Endpoints({name: () for name in ADJUSTMENTS}, tail_all=())
            if mapping_acquisition is not None
            else accepted_endpoints
            if endpoint_selection is not None
            else read_validator(root, previous)
            if previous is not None
            else None
        )
        if endpoints is None:
            if previous is not None and not refresh_all:
                history_check_endpoints(None)  # Missing handoff never authorizes a payload crawl.
            endpoints = Endpoints({name: () for name in ADJUSTMENTS}, tail_all=())
        old_documents = {}
        if previous is not None and not refresh_all and endpoints.tail_all is None:
            publication, endpoints = publish_legacy_tail(
                root, previous, endpoints, documents=old_documents, source_sha256=current_sha256
            )
            previous = publication["source"]
            current_sha256 = publication["source_sha256"]
            if endpoint_selection is not None:
                endpoint_selection = replace(
                    endpoint_selection, generation=publication["source_sha256"], tail_all=endpoints.tail_all
                )
        old_extent = (
            mapping_acquisition.contribution_extent
            if mapping_acquisition is not None
            else _manifest_extent(root, previous)
            if previous is not None and refresh_all and not previous.get("validator")
            else session_extent(endpoints)
        )
        prior_nonempty = {name for name, rows in endpoints.items() if rows}
        if not prior_nonempty and old_extent:
            prior_nonempty = set(ADJUSTMENTS)  # Legacy receipts establish data without per-view endpoints.
        if requested_start is not None and old_extent and from_date > old_extent["from"]:
            raise DownloadError(
                f"from date {from_date} would exclude previously stored sessions from {old_extent['from']}"
            )
        extending = stored_start is not None and history_start < stored_start
        check = "not_required"
        comparison = endpoint_selection.comparison if endpoint_selection is not None else None
        if previous is not None and not refresh_all and not extending:
            if not any(endpoints.values()):
                check = "no_stored_sessions"
            else:
                if comparison is None:
                    comparison = fetch_history(
                        client,
                        symbol,
                        endpoints,
                        asof,
                        cutoff=end,
                    )
                    # Cache only comparisons made here. A supplied approval is
                    # already held with its producer's request and workflow scope.
                    selected_check = endpoint_selection or EndpointSelection(
                        str(store),
                        symbol,
                        current_sha256,
                        end_text,
                        asof,
                        tuple((name, tuple(rows)) for name, rows in endpoints.items()),
                        tail_all=endpoints.tail_all,
                    )
                    context.endpoint_selections[symbol] = replace(
                        selected_check,
                        matched=comparison.matched,
                        comparison=comparison,
                        tail_all=endpoints.tail_all,
                    )
                check = (
                    "matched"
                    if comparison.matched
                    else "latest_session"
                    if comparison.decision == "latest_session"
                    else "mismatch"
                )
        full_history = previous is None or refresh_all or extending or check == "mismatch"
        selected_observations = dict(correction_observations or {})
        if (
            comparison is not None
            and not comparison.matched
            and full_history
            and not correction_evidence_complete
        ):
            selected_observations = (
                merge_observations(selected_observations, {"all": comparison.live_all})
                if selected_observations
                else {"all": comparison.live_all}
            )
        correction = None
        preserves_correction_timestamps = False
        previous_session = endpoints.tail_all[-2][0] if check == "latest_session" else None
        if check == "latest_session":
            row = next(
                row
                for row in comparison.live_all
                if timestamp(row[0]).astimezone(NEW_YORK).date()
                == timestamp(comparison.correction_session).astimezone(NEW_YORK).date()
            )
            correction_asof = (
                endpoint_selection.comparison_asof if endpoint_selection is not None else None
            ) or asof
            correction_start, correction_end = _endpoint_window(row, correction_asof, cutoff=previous_end)
            correction_key = (
                symbol,
                current_sha256,
                correction_start,
                correction_end,
                correction_asof,
            )
            correction = context.correction_acquisitions.get(correction_key)
            if correction is None:
                take = getattr(client, "take_adjustments", None)
                state = (
                    take(symbol, correction_start, correction_end, correction_asof)
                    if take
                    else AdjustmentAcquisition(symbol, correction_start, correction_end, correction_asof)
                )
                if state.completed is None and "all" not in state.observed:
                    state.accept(
                        "all",
                        CompletedBars(symbol, "all", correction_start, correction_end, correction_asof, (row,)),
                    )
                correction = state.finish(
                    lambda name: client.fetch(
                        symbol, name, correction_start, correction_end, asof=correction_asof
                    )
                )
                context.correction_acquisitions[correction_key] = correction
            preserves_correction_timestamps = all(
                endpoints[name]
                and correction.views[name]
                and timestamp(endpoints[name][-1][0]) == timestamp(correction.views[name][-1][0])
                for name in ADJUSTMENTS
            )
            endpoints = _incremental_endpoints(endpoints, correction.views, correction_start)
        restarted = False
        for attempt in range(2):
            observation_conflict = None
            start = history_start if full_history else previous_end
            request = {
                "symbol": symbol,
                "start": start.isoformat().replace("+00:00", "Z"),
                "end_exclusive": end_text,
                "asof": asof,
                "feed": "sip",
                "currency": "USD",
                "timeframe": "1Day",
            }
            if correction is not None and start == end:
                request["start"] = correction_start.isoformat().replace("+00:00", "Z")
                acquired = correction
                views = {name: () for name in ADJUSTMENTS}
                selected_endpoints = endpoints
                break
            take = getattr(client, "take_adjustments", None)
            acquisition = (
                mapping_acquisition.state
                if mapping_acquisition is not None
                else take(symbol, start, end, asof)
                if take
                else AdjustmentAcquisition(symbol, start, end, asof)
            )
            fetch = getattr(client, "fetch_acquired", client.fetch)
            try:
                if mapping_acquisition is not None:
                    acquired = mapping_acquisition.finish(
                        lambda adjustment, lower, upper: fetch(symbol, adjustment, lower, upper, asof=asof),
                        on_progress=on_mapping_progress,
                    )
                else:
                    acquired = acquisition.finish(
                        lambda adjustment: fetch(
                            symbol,
                            adjustment,
                            start,
                            end,
                            asof=asof if asof != end.date().isoformat() else None,
                        )
                    )
            except BarsSymbolUnavailable as error:
                if (
                    previous is None
                    and attempt == 0
                    and not acquisition.observed
                    and mapping_acquisition is None
                    and error.symbol == symbol
                ):
                    raise InitialPricingUnavailable(request, error) from error
                # A completed observation, even empty, contradicts a later rejection.
                raise established_pricing_rejection(symbol, error) from error
            views = acquired.views
            if mapping_acquisition is None and any(
                month_of(row) < start.strftime("%Y-%m") or month_of(row) > anchor
                for rows in views.values()
                for row in rows
            ):
                raise DownloadError("provider rows do not fit the requested session-month range")
            selected_endpoints = (
                acquired.endpoints if full_history else _incremental_endpoints(endpoints, views, start)
            )
            empties_history = full_history and any(
                name in prior_nonempty and not rows for name, rows in views.items()
            )
            if empties_history and not attempt:
                # A replacement erasing a nonempty view needs one fresh full
                # acquisition. Its completed retained comparison still applies.
                full_history, restarted, check = True, True, "changed_during_acquisition"
                continue
            observed_instants = {}
            if full_history and selected_observations:
                accepted = getattr(client, "confirmed_observations", None)
                try:
                    observed_instants = accepted(acquired, selected_observations) if accepted else None
                    if observed_instants is None:
                        observed_instants = accept_observations(
                            symbol, views, selected_observations, allow_all_context_conflicts=True
                        )
                except ProviderObservationConflict as error:
                    if (
                        correction_cause != "selected_all_rows_changed"
                        or getattr(error, "confirmed_observations", None) is None
                    ):
                        raise
                    observation_conflict = error
                    observed_instants = error.confirmed_observations
            # Matching first/latest all already approved the old generation.
            # Append never requests overlap or confirms its historical first rows again.
            if mapping_acquisition is not None:
                first_ok = mapping_acquisition.confirm(
                    lambda adjustment, lower, upper: client.fetch(symbol, adjustment, lower, upper, asof=asof),
                    on_progress=on_mapping_progress,
                )
                if not first_ok:
                    # The independently observed contradiction invalidates this
                    # newly acquired artifact.  Retrying the same completed
                    # scope cannot erase it or repeat its confirmation.
                    raise DownloadError(
                        "mapped acquisition changed during confirmation; owning recovery required"
                    )
            else:
                first_ok = not full_history or _endpoints_match(
                    client,
                    symbol,
                    {
                        name: tuple(
                            row
                            for row in selected_endpoints[name][:1]
                            if timestamp(row[0]) not in observed_instants.get(name, ())
                        )
                        for name, _ in acquired.observed
                    },
                    asof,
                    cutoff=end,
                )
            # Removing published history requires a fresh confirmation. The planned
            # response is consumed once, so the bounded retry makes exact requests.
            # Ordinary empty appends must never enter this replacement-only guard.
            if first_ok:
                break
            if attempt:
                raise DownloadError("provider pricing changed during acquisition twice; publication unchanged")
            full_history, restarted, check = True, True, "changed_during_acquisition"
        read_selected = append_reader(old_documents, retained_partitions)
        acquired_extent = acquired.extent if any(views.values()) else None
        if mapping_acquisition is not None and mapping_acquisition.publication_assembly is not None:
            assembled = mapping_acquisition.publication_assembly
            changed_views, update, old_documents = (
                assembled["changed_views"],
                assembled["update"],
                assembled["old_documents"],
            )
        else:
            changed_views = (
                updated_boundaries(root, previous, anchor, views, full_history=True, read=read_selected)
                if full_history
                else incremental_boundaries(
                    root,
                    previous,
                    anchor,
                    views,
                    correction=correction.views if correction else None,
                    session=comparison.correction_session if correction else None,
                    read=read_selected,
                )
            )
            update = (
                merge_ranges(old_extent, acquired_extent)
                if full_history
                else merge_ranges(acquired_extent, correction.extent if correction else None)
            )
            if mapping_acquisition is not None:
                mapping_acquisition.publication_assembly = {
                    "changed_views": changed_views,
                    "update": update,
                    "old_documents": old_documents,
                }
                if on_mapping_progress is not None:
                    on_mapping_progress(mapping_acquisition)
        from .observation_recovery import resolve as resolve_observation_conflict

        written = publish_acquired(
            root,
            previous,
            symbol,
            anchor,
            request,
            history_start,
            selected_endpoints,
            changed_views,
            update,
            repair_payloads=repair_payloads,
            on_check=on_check,
            acquisition_evidence_sha256=acquisition_evidence_sha256,
            history_correction_id=history_correction_id,
            history_correction_scope="full_history" if full_history else "latest_session",
            old_documents=old_documents,
            adjustment_acquisition=acquired,
            observation_conflict=observation_conflict,
            observation_conflict_resolver=lambda conflict: resolve_observation_conflict(
                root,
                conflict,
                symbol=symbol,
                generation=current_sha256,
                correction_id=history_correction_id,
                request=request,
                client=client,
            ),
            session_correction={
                "session": comparison.correction_session,
                "previous_session": previous_session,
                "preserves_timestamps": preserves_correction_timestamps,
                "source_sha256": current_sha256,
                "unchanged_ancestors": [
                    change["source_sha256"]
                    for change in previous.get("history_changes", ())
                    if change["changed_from"] is None
                ],
                "acquisition": correction.proof,
            }
            if correction
            else None,
            preserve_correction=not full_history,
            previous_source_sha256=current_sha256,
            activity_views=(views,) if correction is None else (views, correction.views),
            full_activity=full_history,
            replacement=full_history,
            comparison_mappings=endpoint_selection.comparison_mappings if endpoint_selection else None,
        )
        if full_history:
            from .full_publication import accept_full_publication

            accept_full_publication(context, written["source"], written["source_sha256"], selected_endpoints)
            event(
                "pricing_replacement_outcome",
                symbol=symbol,
                previous_generation=current_sha256,
                source_generation=written["source_sha256"],
                generation_changed=current_sha256 != written["source_sha256"],
                effective_prices_changed=written["changed"],
                files_written=written["files_written"],
                updated_boundaries=written["updated_boundaries"],
                first_all=selected_endpoints["all"][0] if selected_endpoints["all"] else None,
            )
        elif correction is None and comparison is not None and comparison.matched:
            from .full_publication import accept_approved_append

            accept_approved_append(
                context,
                written["source"],
                written["source_sha256"],
                selected_endpoints,
                predecessor_generation=current_sha256,
                comparison=comparison,
            )
        return {
            "symbol": symbol,
            "correction_completion": written.get("correction_completion"),
            "anchor_month": anchor,
            "request": request,
            "mode": "initial"
            if previous is None
            else "full_refresh"
            if full_history
            else "latest_session"
            if correction
            else "update",
            "consistency_check": check,
            "completed_scope": "full_history" if full_history else "latest_session" if correction else "append",
            "updated_boundaries": written["updated_boundaries"],
            "files_written": written["files_written"],
            "source_sha256": written["source_sha256"],
            **{
                key: written["source"][key]
                for key in ("latest_session_correction", "history_changes")
                if key in written["source"]
            },
            "recovered": recovered,
            "restarted": restarted,
            "has_data": any(selected_endpoints.values()),
            "adjustment_acquisition": acquired.proof,
            "changed": written["changed"],
            "history_start": written["source"]["history_start"],
            "pending_update": written["pending_update"],
        }


def read_pricing_views(store: Path | str, symbol: str) -> dict:
    """Internal handoff reader: current month replaces its overlap, never appends it."""
    symbol = symbol_label(symbol)
    store = Path(store).absolute()
    if read_document(store / "store.manifest.json") != STORE_DOCUMENT:
        raise DownloadError("not a standalone pricing store")
    root = regular_path(store, f"end_of_day/pricing/{symbol}", published=True)
    with ticker_lock(root, exclusive=False):
        return _read_locked_views(root, symbol)


def _read_locked_views(root: Path, symbol: str) -> dict:
    if regular_path(root, ".pending.json").exists():
        raise DownloadError("pricing publication is incomplete; resume the downloader")
    source = load_source(root, symbol)
    if source is None:
        raise DownloadError("no published pricing source")
    completed = read_boundary(root, source, "completed_years")
    year = read_boundary(root, source, "current_year")
    month = read_boundary(root, source, "current_month")
    year_prefix = _select(year, lambda value: value < source["anchor_month"])
    return _join(completed, _join(year_prefix, month))

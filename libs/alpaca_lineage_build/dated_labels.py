"""Prefer observed rename periods or uniquely dated actions to a mapped alias.

This label producer consumes completed ownership and numerical choices. It never
selects an owner or a price, and never compares prices or opens storage. Provider
rename observations support the chronology; the actual source intervals supply
its dates, because a provider processing date is not an effective trading date.
"""

from bisect import bisect_left, bisect_right
from collections import defaultdict

NAME = "observed_rename_periods_over_mapped_alias_v1"


def _roundtrip(spans, edges, actions, evidence):
    preferences, reasons = defaultdict(set), []
    for broad, temporary in sorted(edges):
        if (temporary, broad) not in edges:
            continue
        if any(
            (old in (broad, temporary) or new in (broad, temporary))
            and (old, new) not in ((broad, temporary), (temporary, broad))
            for old, new in edges
        ):
            continue
        for (pid, label), (first, last) in spans.items():
            if label != temporary or (pid, broad) not in spans:
                continue
            lower, upper = spans[pid, broad]
            if not lower < first <= last < upper:
                continue
            if not any(first <= (a.get("process_date") or "") <= last for a in actions[broad, temporary]):
                continue
            if not any((a.get("process_date") or "") > last for a in actions[temporary, broad]):
                continue
            if not any(
                a.get("action_type") in ("forward_split", "reverse_split")
                and a.get("symbol") == broad
                and (a.get("ex_date") or a.get("effective_date")) == first
                for facts in evidence.values()
                for a in facts.get("corporate_actions", ())
            ):
                continue
            preferences[pid, broad].add((first, last, temporary))
            reasons.append(
                {
                    "public_id": pid,
                    "mapped_alias": broad,
                    "supported_label": temporary,
                    "observed_span": [first, last],
                    "reason": "A provider split effective at the observed temporary source start and a unique round-trip rename route support the temporary label over the spanning label.",
                    "limits": "Processing dates bound the route, not its effective start; only existing label collisions inside the observed temporary interval are resolved.",
                }
            )
    return preferences, reasons


def _paired_destination_routes(labels, evidence):
    """Return ordered aliases from independently sourced identical events."""
    candidates = []
    for facts in evidence.values():
        for action in facts.get("corporate_actions", ()):
            rate = action.get("new_rate", action.get("rate"))
            event_date = action.get("effective_date") or action.get("ex_date")
            if (
                action.get("action_type") == "name_change"
                or action.get("new_symbol") not in labels
                or action.get("source_symbol") not in labels
                or not action.get("id")
                or not action.get("new_cusip")
                or not action.get("source_cusip")
                or not event_date
                or not action.get("process_date")
                or not action.get("record_date")
                or not action.get("payable_date")
                or rate is None
            ):
                continue
            candidates.append((action, event_date, rate))
    routes = defaultdict(list)
    for before, before_event, before_rate in candidates:
        for after, after_event, after_rate in candidates:
            old, new = before["new_symbol"], after["new_symbol"]
            if (
                old == new
                or before.get("id") == after.get("id")
                or before["source_symbol"] == after["source_symbol"]
                or before["source_cusip"] == after["source_cusip"]
                or before["process_date"] >= after["process_date"]
                or before["action_type"] != after["action_type"]
                or before["new_cusip"] != after["new_cusip"]
                or before_event != after_event
                or before_rate != after_rate
                or before["record_date"] != after["record_date"]
                or before["payable_date"] != after["payable_date"]
            ):
                continue
            routes[old, new].append((before, after, before_event))
    return routes


def _route_support(edges, actions, paired_routes):
    routes = defaultdict(list)
    for edge in edges:
        routes[edge].append({"kind": "name_change", "actions": actions[edge]})
    for edge, pairs in paired_routes.items():
        for before, after, event_date in pairs:
            routes[edge].append(
                {
                    "kind": "paired_destination_event",
                    "actions": [before, after],
                    "before": before,
                    "after": after,
                    "event_date": event_date,
                }
            )
    return routes


def _route_applies_to_predecessor_end(support, predecessor_end):
    if support["kind"] == "name_change":
        return any(
            action.get("ex_date") or action.get("effective_date") or action.get("process_date")
            for action in support["actions"]
        )
    return (
        support["kind"] == "paired_destination_event"
        and support["before"]["process_date"] <= predecessor_end < support["after"]["process_date"]
        and predecessor_end < support["event_date"]
    )


def _backfilled_successor_prefix(spans, intervals, routes, evidence):
    """Prefer a bounded predecessor over a successor endpoint mapped backward.

    A unique dated provider route and a longer successor source support only the
    predecessor's actually observed intervals. Reverse routes, competing chains
    and independently named successor activity remain explicit ambiguity.
    """
    outgoing, incoming = defaultdict(set), defaultdict(set)
    for old, new in routes:
        outgoing[old].add(new)
        incoming[new].add(old)
    preferences, reasons = defaultdict(set), []
    for old, new in sorted(routes):
        if (new, old) in routes or len(outgoing[old]) != 1 or len(incoming[new]) != 1:
            continue
        for (pid, label), (old_first, old_last) in spans.items():
            if label != old or (pid, new) not in spans:
                continue
            new_first, new_last = spans[pid, new]
            if not new_first <= old_first <= old_last < new_last:
                continue
            supports = [
                support for support in routes[old, new] if _route_applies_to_predecessor_end(support, old_last)
            ]
            if not supports:
                continue
            route_actions = [action for support in supports for action in support["actions"]]
            contrary = any(
                action not in route_actions
                and (action.get("symbol") == new or action.get("new_symbol") == new)
                and old_first
                <= (action.get("ex_date") or action.get("effective_date") or action.get("process_date") or "")
                <= old_last
                for facts in evidence.values()
                for action in facts.get("corporate_actions", ())
            )
            if contrary:
                continue
            for lower, upper in intervals[pid, old]:
                if new_first <= lower <= upper <= old_last:
                    preferences[pid, new].add((lower, upper, old))
            if preferences[pid, new]:
                reasons.append(
                    {
                        "public_id": pid,
                        "mapped_alias": new,
                        "supported_label": old,
                        "rename": [old, new],
                        "observed_span": [old_first, old_last],
                        "continuation": "bounded_predecessor_only",
                        "route_support": sorted({support["kind"] for support in supports}),
                        "reason": "A unique dated provider route and a bounded own-label predecessor run are more specific than a backfilled successor endpoint.",
                        "limits": "Only directly observed predecessor intervals are selected; reverse routes, competing chains, different destination terms, a noncontinuing successor and independently named successor activity preserve ambiguity.",
                    }
                )
    return preferences, reasons


def _merge_preferences(target, additions):
    for key, values in additions.items():
        target[key].update(values)


def plan(reports, evidence, *, requests=None):
    """Return dated label preferences from held metadata, including limitations."""
    edges = set()
    actions = defaultdict(list)
    for facts in evidence.values():
        for action in facts.get("corporate_actions", ()):
            if action.get("action_type") == "name_change":
                old, new = action.get("old_symbol"), action.get("new_symbol")
                if old and new and old != new:
                    edges.add((old, new))
                    actions[old, new].append(action)
    paired_routes = _paired_destination_routes(reports, evidence)
    routes = _route_support(edges, actions, paired_routes)
    action_pair = len(reports) == 2 and any(
        action.get("symbol") in reports
        and (action.get("ex_date") or action.get("effective_date") or action.get("process_date"))
        for facts in evidence.values()
        for action in facts.get("corporate_actions", ())
    )
    dated_direct_pair = len(reports) == 2 and any(
        old in reports
        and new in reports
        and any(
            action.get("ex_date") or action.get("effective_date") or action.get("process_date")
            for action in actions[old, new]
        )
        for old, new in routes
    )
    if (
        not action_pair
        and not dated_direct_pair
        and (len(reports) < 3 or not any(old in reports and new in reports for old, new in routes))
    ):
        return {}, []
    intervals = defaultdict(list)
    cusips = defaultdict(set)
    for source, report in reports.items():
        for segment in report["correlated"]["segments"]:
            if segment["adjustment"] != "raw" or segment["historical_symbol"] != source:
                continue
            first = segment.get("first_session_date", segment.get("from"))
            last = segment.get("last_session_date", segment.get("to"))
            if first and last:
                key = segment["security_identity"]["security_id"], source
                intervals[key].append((first, last))
                cusip = segment.get("canonical_security", {}).get("cusip")
                if cusip:
                    cusips[key].add(cusip)
    spans = {key: (min(a for a, _ in parts), max(b for _, b in parts)) for key, parts in intervals.items()}
    backfilled, backfilled_reasons = _backfilled_successor_prefix(spans, intervals, routes, evidence)
    if action_pair:
        if routes:
            preferences, reasons = _roundtrip(spans, edges, actions, evidence)
            _merge_preferences(preferences, backfilled)
            reasons.extend(backfilled_reasons)
            return {key: sorted(value) for key, value in preferences.items()}, reasons
        preferences, reasons = {}, []
        left, right = sorted(reports)
        for (pid, label), span in spans.items():
            if label != left or spans.get((pid, right)) != span:
                continue
            first, last = span
            if not all(
                (requests or {}).get(source, reports[source].get("pricing_request", {})).get("start", "")[:10]
                > last
                for source in (left, right)
            ):
                continue
            # A direct rename is a competing dated route, not a dividend vote.
            if any(old in reports or new in reports for old, new in edges):
                continue
            supported = {
                action["symbol"]
                for facts in evidence.values()
                for action in facts.get("corporate_actions", ())
                if action.get("symbol") in reports
                and first
                <= (action.get("ex_date") or action.get("effective_date") or action.get("process_date") or "")
                <= last
            }
            if len(supported) != 1:
                continue
            preferred = next(iter(supported))
            alias = right if preferred == left else left
            preferences[pid, alias] = [(first, last, preferred)]
            reasons.append(
                {
                    "public_id": pid,
                    "mapped_alias": alias,
                    "supported_label": preferred,
                    "observed_span": [first, last],
                    "reason": "Only one coextensive same-owner label has contemporaneous named provider actions; it is the more likely historical label.",
                    "limits": "A later completed request supports stopped history; empty/manual request scopes remain an inference limit. Action dates do not establish a rename date or extend into future alias-only history.",
                }
            )
        return preferences, reasons
    outgoing, incoming = defaultdict(set), defaultdict(set)
    for old, new in edges:
        outgoing[old].add(new)
        incoming[new].add(old)
    preferences, reasons = _roundtrip(spans, edges, actions, evidence)
    _merge_preferences(preferences, backfilled)
    reasons.extend(backfilled_reasons)
    for old, new in sorted(edges):
        if len(outgoing[old]) != 1 or len(incoming[new]) != 1:
            continue
        for pid, label in spans:
            if label != old or (pid, new) not in spans:
                continue
            old_first, old_last = spans[pid, old]
            new_first, new_last = spans[pid, new]
            if old_last >= new_first:
                continue  # Overlapping direct routes do not establish one transition.
            relevant_actions = [
                action
                for action in actions[old, new]
                if (not action.get("process_date") or old_first <= action["process_date"])
            ]
            if not relevant_actions:
                continue
            for (owner, alias), (first, last) in spans.items():
                if owner != pid or alias in (old, new) or alias in outgoing or alias in incoming:
                    continue
                if first > old_last or last < new_first:
                    continue
                # A separate contemporaneous provider market observation is
                # positive contrary evidence. Current lookup exchange/status is
                # not dated historical market evidence.
                contrary = any(
                    action.get("symbol") == alias and old_first <= (action.get("process_date") or "") <= new_last
                    for facts in evidence.values()
                    for action in facts.get("corporate_actions", ())
                )
                if contrary:
                    continue
                for preferred in (old, new):
                    for lower, upper in intervals[pid, preferred]:
                        preferences[pid, alias].add((lower, upper, preferred))
                reasons.append(
                    {
                        "public_id": pid,
                        "mapped_alias": alias,
                        "rename": [old, new],
                        "observed_transition": [old_last, new_first],
                        "reason": "Disjoint own-label rename periods are more specific dated evidence than a mapped alias spanning both periods.",
                        "limits": "Processing date is not the trading transition; uncovered dates and competing direct labels remain ambiguous.",
                        "identifier_disagreements": [
                            {"field": field, "observed": action[field], "accepted": sorted(cusips[pid, symbol])}
                            for action in relevant_actions
                            for field, symbol in (("old_cusip", old), ("new_cusip", new))
                            if action.get(field)
                            and cusips[pid, symbol]
                            and action[field] not in cusips[pid, symbol]
                        ],
                    }
                )
    return {key: sorted(value) for key, value in preferences.items()}, reasons


def select_labels(pid, day, labels, preferences):
    selected = set(labels)
    for alias in labels:
        preferred = {label for lower, upper, label in preferences.get((pid, alias), ()) if lower <= day <= upper}
        if len(preferred) == 1 and preferred <= set(labels):
            selected.discard(alias)
    return sorted(selected)


def project(inputs, reports, evidence, *, context=None, decision=None, date_cache=None):
    """Project selected reports once, carrying every numerical/ownership field.

    Context can include frozen segments to establish chronology, but only the
    selected reports are changed. No rows are accessed for a whole-segment label
    change; an interior cut consumes only the already assembled timestamp grid.
    """
    preferences, reasons = (
        plan(reports if context is None else context, evidence) if decision is None else decision
    )
    if not preferences:
        return reports, {"producer": NAME, "changes": [], "reasons": reasons}
    result = dict(reports)
    changes = []
    dates = {} if date_cache is None else date_cache
    for source, report in reports.items():
        projected = []
        for segment in report["correlated"]["segments"]:
            pid = segment["security_identity"]["security_id"]
            labels = segment.get("observation_tickers") or [segment["historical_symbol"]]
            routes = {alias: preferences[pid, alias] for alias in labels if (pid, alias) in preferences}
            first = segment.get("first_session_date", segment.get("from"))
            last = segment.get("last_session_date", segment.get("to"))
            if len(labels) < 2 or not routes or not first or not last:
                projected.append(segment)
                continue
            relevant = {
                alias: [(lo, hi, label) for lo, hi, label in parts if lo <= last and first <= hi]
                for alias, parts in routes.items()
            }
            relevant = {alias: parts for alias, parts in relevant.items() if parts}
            if not relevant:
                projected.append(segment)
                continue
            points = {segment["row_start"], segment["row_end"] + 1}
            interior = any(
                first < lo <= last or first <= hi < last for parts in relevant.values() for lo, hi, _ in parts
            )
            grid = None
            if interior:
                rows = inputs[source].views[segment["adjustment"]]
                offset = segment["row_start"] - 1
                key = id(rows), offset, segment["row_end"]
                if key not in dates:
                    # Assemble only the selected segment's timestamps, sharing
                    # accepted physical aliases across all adjustment views.
                    from libs.alpaca_pricing_download.contract import NEW_YORK, timestamp

                    dates[key] = [
                        timestamp(row[0]).astimezone(NEW_YORK).date().isoformat()
                        for row in rows[offset : segment["row_end"]]
                    ]
                grid = dates[key]
                for parts in relevant.values():
                    for lo, hi, _ in parts:
                        points.add(max(segment["row_start"], offset + bisect_left(grid, lo) + 1))
                        points.add(min(segment["row_end"] + 1, offset + bisect_right(grid, hi) + 1))
            cuts = sorted(point for point in points if segment["row_start"] <= point <= segment["row_end"] + 1)
            for left, stop in zip(cuts, cuts[1:]):
                if left == stop:
                    continue
                lower, upper = (
                    (grid[left - 1 - offset], grid[stop - 2 - offset]) if grid is not None else (first, last)
                )
                selected = set(labels)
                for alias, parts in relevant.items():
                    preferred = {label for lo, hi, label in parts if lo <= lower and upper <= hi}
                    # Multiple plausible chains stay visible, together with the
                    # alias; no lexical or numerical winner decides a label.
                    if len(preferred) == 1 and preferred <= set(labels):
                        selected.discard(alias)
                if (
                    sorted(selected) == sorted(labels)
                    and left == segment["row_start"]
                    and stop == segment["row_end"] + 1
                ):
                    projected.append(segment)
                    continue
                part = {
                    **segment,
                    "row_start": left,
                    "row_end": stop - 1,
                    "observation_tickers": sorted(selected),
                }
                if grid is not None:
                    part.update(
                        {"from": lower, "to": upper, "first_session_date": lower, "last_session_date": upper}
                    )
                    for name in ("first_timestamp", "last_timestamp", "row_count"):
                        part.pop(name, None)  # Publication owns newly split boundary fields.
                projected.append(part)
                changes.append(
                    {
                        "source": source,
                        "public_id": pid,
                        "adjustment": segment["adjustment"],
                        "row_start": left,
                        "row_end": stop - 1,
                        "before": list(labels),
                        "after": sorted(selected),
                    }
                )
        if projected != report["correlated"]["segments"]:
            result[source] = {**report, "correlated": {**report["correlated"], "segments": projected}}
    return result, {"producer": NAME, "changes": changes, "reasons": reasons}


def project_completed_group(
    previous, documents, evidence, receipt_generations, *, date_inputs=None, decision=None, session_cuts=None
):
    """Build a selected historical label correction for normal journal publication.

    The caller owns complete-group selection and generation applicability. These
    are held accepted receipts/assignments and provider-only metadata, not paths.
    The returned completed artifacts must be carried through retry/publication;
    consumers must not call this producer again to confirm its result.
    ``date_inputs[kind][source]`` supplies already selected timestamps only if a
    real partition-interior cut needs them. No provider/pricing work is allowed.
    """
    from .assignment_handoff import produce
    from .contract import document_digest

    context = {}
    partitions = defaultdict(dict)
    for source, parts in documents.items():
        context[source] = {
            "correlated": {"segments": []},
            "pricing_request": previous[source].get("pricing_request", {}),
        }
        for kind, document in parts.items():
            segments = [
                {**segment, "adjustment": entry["adjustment"]}
                for entry in document["adjustments"]
                for segment in entry["segments"]
                if segment["branch"] == "correlated"
            ]
            context[source]["correlated"]["segments"].extend(segments)
            if session_cuts is not None and previous[source].get("pricing_request", {}).get("asof") == "-":
                context[source].setdefault("uncorrelated", {"segments": []})["segments"].extend(
                    {**segment, "adjustment": "raw"}
                    for entry in document["adjustments"]
                    if entry["adjustment"] == "raw"
                    for segment in entry["segments"]
                    if segment["branch"] == "uncorrelated"
                )
            partitions[kind][source] = {"correlated": {"segments": segments}}
    receipts = dict(previous)
    changed_documents = defaultdict(dict)
    trace = {"producer": NAME, "changes": [], "reasons": []}
    planned = plan(context, evidence) if decision is None else decision
    occupations = ()
    if session_cuts is not None:
        from . import retained_split_renames

        occupations, assessments = retained_split_renames.plan(previous, evidence, context)
        planned = planned[0], [*planned[1], *({"split_rename_assessment": item} for item in assessments)]
    trace["plan"] = planned
    completed_reports = {}
    date_cache = {}
    for kind, reports in partitions.items():
        projected, label_trace = project(
            (date_inputs or {}).get(kind, {}),
            reports,
            evidence,
            context=context,
            decision=planned,
            date_cache=date_cache,
        )
        changes = label_trace["changes"]
        if occupations:

            def split_dates(source, segment, points):
                return session_cuts.split(
                    segment, points, lambda: date_inputs[kind][source].views[segment["adjustment"]]
                )

            projected, refined = retained_split_renames.project(projected, occupations, split_dates)
            changes = [*changes, *refined]
        completed_reports[kind] = projected
        trace["changes"].extend({**change, "partition": kind} for change in changes)
        trace["reasons"] = label_trace["reasons"]
        for source, report in projected.items():
            if report is reports[source]:
                continue
            original = documents[source][kind]
            changed = {**original, "adjustments": []}
            for entry in original["adjustments"]:
                segments = [segment for segment in entry["segments"] if segment["branch"] != "correlated"]
                for segment in report["correlated"]["segments"]:
                    if segment["adjustment"] != entry["adjustment"]:
                        continue
                    part = {key: value for key, value in segment.items() if key != "adjustment"}
                    if "first_timestamp" not in part:
                        rows = date_inputs[kind][source].views[entry["adjustment"]]
                        part["first_timestamp"] = rows[part["row_start"] - 1][0]
                        part["last_timestamp"] = rows[part["row_end"] - 1][0]
                        part["row_count"] = part["row_end"] - part["row_start"] + 1
                    segments.append(part)
                changed["adjustments"].append(
                    {**entry, "segments": sorted(segments, key=lambda item: item["row_start"])}
                )
            generation = document_digest(changed)
            if receipts[source] is previous[source]:
                prior = previous[source]
                receipts[source] = {
                    **prior,
                    "boundaries": dict(prior["boundaries"]),
                    "assignment_handoffs": dict(prior.get("assignment_handoffs", {})),
                    "dated_label_projection": {
                        "producer": NAME,
                        "previous_receipt_generation": receipt_generations[source],
                        "pricing_generation": prior["source_sha256"],
                        "previous_boundaries": prior["boundaries"],
                        "ownership_unchanged": True,
                        "selection_unchanged": True,
                    },
                }
            receipt = receipts[source]
            receipt["boundaries"][kind] = {**previous[source]["boundaries"][kind], "sha256": generation}
            receipt["assignment_handoffs"][kind] = produce(changed, generation)
            receipt["assignment_handoff_kinds"] = sorted(receipt["assignment_handoffs"])
            changed_documents[source][kind] = changed
    if changed_documents:
        from datetime import date, timedelta

        episodes = defaultdict(set)
        for reports in completed_reports.values():
            for report in reports.values():
                for segment in report["correlated"]["segments"]:
                    if segment["adjustment"] != "raw" or segment.get("observation_selection") != "selected":
                        continue
                    owner = segment["security_identity"]["security_id"]
                    end = (date.fromisoformat(segment["to"]) + timedelta(days=1)).isoformat()
                    for label in segment.get("observation_tickers", (segment["historical_symbol"],)):
                        episodes[owner].add((segment["from"], end, label))
        identities = {
            owner: [
                {"start_inclusive": first, "end_exclusive": end, "symbol": label}
                for first, end, label in sorted(parts)
            ]
            for owner, parts in episodes.items()
        }
        # This is the existing label-only serving handoff: old numerical
        # acceptance and exact dates remain valid while labels are projected.
        affected_owners = {change["public_id"] for change in trace["changes"]}
        for occupation in occupations:
            name, pid = occupation.old, occupation.owner
            routes = [
                (segment["last_timestamp"], segment["ticker_ownership_interval"])
                for kind, reports in completed_reports.items()
                if name in reports
                for segment in reports[name]["correlated"]["segments"]
                if segment["adjustment"] == "raw"
                and segment["security_identity"]["security_id"] == pid
                and segment["historical_symbol"] == name
                and segment.get("ticker_ownership_interval") in occupation.intervals
                and (kind != "current_year" or segment["from"][:7] < previous[name]["anchor_month"])
            ]
            if routes:
                receipts[name] = {
                    **receipts[name],
                    "observation_routes": {
                        **receipts[name]["observation_routes"],
                        pid: list(max(routes, key=lambda route: route[0])),
                    },
                }
        for source, prior in previous.items():
            if not affected_owners.intersection(
                identity["security_id"] for identity in prior["identity_memberships"]
            ):
                continue
            receipts[source] = {
                **receipts[source],
                "dated_market_projection_version": 1,
                "dated_market_projection": {
                    "version": 1,
                    "previous_receipt_generation": receipt_generations[source],
                    "pricing_generation": prior["source_sha256"],
                    "previous_boundaries": prior["boundaries"],
                    "selection_unchanged": True,
                    "identities": {
                        pid: values
                        for pid, values in identities.items()
                        if pid in {identity["security_id"] for identity in prior["identity_memberships"]}
                    },
                },
            }
    return receipts, dict(changed_documents), trace


def project_observation_frame(dimensions, reports, evidence, row_indexes, *, requests=None):
    """Diagnostic adapter to the same label decision, carrying other dimensions."""
    preferences, reasons = plan(reports, evidence, requests=requests)
    if not preferences:
        return dimensions, {"producer": NAME, "changes": [], "reasons": reasons}
    observations = dict(dimensions["observation"])
    changes = []
    for source, (views, _keys) in row_indexes.items():
        for adjustment, (rows, dates) in views.items():
            for row, day in zip(rows, dates):
                key = source, adjustment, row[0]
                semantic = dimensions["semantic"][key]
                identity = semantic.get("security_identity")
                if not identity:
                    continue
                before = observations[key]
                labels = before.get("observation_tickers") or [semantic.get("historical_symbol")]
                after = select_labels(identity["security_id"], day, labels, preferences)
                if after != labels:
                    observations[key] = {**before, "observation_tickers": after}
                    changes.append(
                        {
                            "source": source,
                            "adjustment": adjustment,
                            "timestamp": row[0],
                            "before": labels,
                            "after": after,
                        }
                    )
    return {**dimensions, "observation": observations}, {
        "producer": NAME,
        "changes": changes,
        "reasons": reasons,
    }

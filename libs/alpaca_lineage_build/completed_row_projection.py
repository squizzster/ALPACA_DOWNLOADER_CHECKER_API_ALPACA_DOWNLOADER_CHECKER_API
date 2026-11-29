"""Assemble newly published rows from already completed, dated decisions.

This owner does no lineage inference or numerical selection. The caller carries
the accepted source generations, completed decision scope and selected raw grid.
"""

from bisect import bisect_left, bisect_right
from copy import deepcopy
from dataclasses import dataclass

from libs.alpaca_end_of_day_security_correlation.row_correlation import row_correlation_rule_order
from libs.alpaca_pricing_download.contract import ADJUSTMENTS

from . import assignment_handoff
from .contract import LineageError, document_digest

_AUTHORITY = object()
PROTECTED_REASONS = frozenset(
    ("certified_pre_entry_carry_forward_non_observation", "terminal_nontrading_carry_forward")
)


def protected_non_observation(segment):
    return bool(PROTECTED_REASONS.intersection(segment.get("reason_codes") or ()))


@dataclass(frozen=True)
class CompletedPredecessorRows:
    metadata: dict
    decision: dict
    control_report: dict
    _authority: object


def _accepted_predecessor(metadata, decision, control_report):
    """Called only by the owning completed-predecessor result adapter."""
    return CompletedPredecessorRows(metadata, decision, control_report, _AUTHORITY)


def _slice(segment, first, last, indexes, timestamps):
    start = indexes[segment["from"]]
    left, right = indexes[first], indexes[last]
    return {
        **segment,
        "row_start": segment["row_start"] + left - start,
        "row_end": segment["row_start"] + right - start,
        "row_count": right - left + 1,
        "from": first,
        "to": last,
        "first_timestamp": timestamps[left],
        "last_timestamp": timestamps[right],
    }


def compose_predecessor(completed, raw_rows, *, policy):
    """Consume the owning predecessor adapter, never caller-authored additions."""
    if not isinstance(completed, CompletedPredecessorRows) or completed._authority is not _AUTHORITY:
        raise LineageError("completed row projection requires its owning producer handoff")
    metadata, decision = completed.metadata, completed.decision
    symbol = decision["symbol"]
    receipt = metadata["receipts"][symbol]
    identity = next(
        item
        for item in receipt["identity_memberships"]
        if item["security_id"] == decision["canonical_security"]["security_id"]
    )
    addition = {
        "sessions": decision["new_sessions"],
        "semantic": {
            "branch": "correlated",
            "historical_symbol": symbol,
            "canonical_security": decision["canonical_security"],
            "security_identity": identity,
        },
        "observation": {
            "observation_selection": decision["observation_selection"],
            "observation_tickers": decision["observation_tickers"],
        },
        "rule": decision["rule"],
        "interval": decision["interval"],
        "producer": {
            "kind": decision["mode"],
            "completed_decision": decision,
            "control_policy": completed.control_report["control_policy"],
        },
    }
    selected = {
        "receipt_generation": metadata["receipt_generations"][symbol],
        "pricing_generation": decision["baseline"]["pricing_generations"][symbol],
    }
    return _compose_source(
        receipt,
        metadata["boundaries"][symbol],
        raw_rows,
        [addition],
        selected=selected,
        expected=selected,
        policy=policy,
    )


def _compose_source(receipt, boundaries, raw_rows, additions, *, selected, expected, policy):
    """Project disjoint completed additions; all earlier assignments stay closed.

    ``selected`` and ``expected`` bind source and receipt generations already
    accepted by their owning selectors. No existing artifact is authenticated.
    Additions carry exact dates, semantic and numerical outputs plus their
    actual producer provenance, never instructions for fresh row inference.
    """
    if selected != expected or selected.get("pricing_generation") != receipt["source_sha256"]:
        raise LineageError("completed row projection selects different source or receipt generations")
    if not selected.get("receipt_generation") or not additions:
        raise LineageError("completed row projection requires an accepted receipt and dated decisions")
    timestamps = [row["t"] if isinstance(row, dict) else row[0] for row in raw_rows]
    dates = [instant[:10] for instant in timestamps]
    indexes = {day: index for index, day in enumerate(dates)}
    selected_dates, by_day = [], {}
    memberships = {item["security_id"]: item for item in receipt["identity_memberships"]}
    rule_orders = {rule.name: index for index, rule in enumerate(policy.row_rules, 1)}
    for addition in additions:
        semantic, observation = addition["semantic"], addition["observation"]
        identity = semantic.get("security_identity") or {}
        if (
            semantic.get("branch") != "correlated"
            or memberships.get(identity.get("security_id")) != identity
            or semantic.get("canonical_security", {}).get("security_id") != identity.get("security_id")
            or observation != {"observation_selection": "selected", "observation_tickers": [receipt["symbol"]]}
            or addition["rule"] not in rule_orders
            or not addition.get("producer")
        ):
            raise LineageError("completed addition changes accepted membership or lacks its selected decision")
        for day in addition["sessions"]:
            if day not in indexes or day in by_day:
                raise LineageError("completed additions overlap or exceed the selected row grid")
            by_day[day] = addition
            selected_dates.append(day)
    selected_dates.sort()
    if not selected_dates:
        raise LineageError("completed row projection has no new rows")
    result_boundaries = dict(boundaries)
    result = {
        **receipt,
        "boundaries": dict(receipt["boundaries"]),
        "assignment_handoffs": dict(receipt["assignment_handoffs"]),
    }
    projected, changed = {name: set() for name in ADJUSTMENTS}, []
    for kind, document in boundaries.items():
        adjustments, touched = [], False
        for view in document["adjustments"]:
            segments = []
            for segment in view["segments"]:
                left = bisect_left(selected_dates, segment["from"])
                right = bisect_right(selected_dates, segment["to"])
                if left == right:
                    segments.append(segment)
                    continue
                if segment["branch"] != "uncorrelated" or protected_non_observation(segment):
                    raise LineageError("completed addition overlaps an already assigned owner")
                affected = selected_dates[left:right]
                cursor, stop = indexes[segment["from"]], indexes[segment["to"]]
                while cursor <= stop:
                    addition = by_day.get(dates[cursor])
                    last = cursor
                    while last < stop and by_day.get(dates[last + 1]) is addition:
                        last += 1
                    part = _slice(segment, dates[cursor], dates[last], indexes, timestamps)
                    if addition is not None:
                        for field in (
                            "reason_codes",
                            "candidate_securities",
                            "market_data_series_identity",
                            "warnings",
                            "identity_confidence",
                            "ticker_ownership_interval",
                        ):
                            part.pop(field, None)
                        part.update(
                            {
                                key: deepcopy(value)
                                for key, value in addition["semantic"].items()
                                if value is not None
                            }
                        )
                        part.update(deepcopy(addition["observation"]))
                        part["correlation_rule"] = {
                            "name": addition["rule"],
                            "order": rule_orders[addition["rule"]],
                        }
                        part["correlation_method"] = addition["rule"]
                        part["completed_decision_provenance"] = deepcopy(addition["producer"])
                        if addition.get("interval") is not None:
                            part["ticker_ownership_interval"] = deepcopy(addition["interval"])
                    segments.append(part)
                    cursor = last + 1
                projected[view["adjustment"]].update(affected)
                touched = True
            adjustments.append({**view, "segments": segments})
        if not touched:
            continue
        output = {**document, "adjustments": adjustments}
        generation = document_digest(output)
        result_boundaries[kind] = output
        result["boundaries"][kind] = {**receipt["boundaries"][kind], "sha256": generation}
        result["assignment_handoffs"][kind] = assignment_handoff.produce(output, generation)
        changed.append(kind)
    if any(days != set(selected_dates) for days in projected.values()):
        raise LineageError("completed additions do not cover every accepted adjustment view")
    added_rows = len(selected_dates) * len(ADJUSTMENTS)
    result.update(
        correlated_rows=receipt["correlated_rows"] + added_rows,
        unresolved_rows=receipt["unresolved_rows"] - added_rows,
        correlation_policy=policy.provenance(),
        versions={
            **receipt["versions"],
            "correlation": policy.implementation_correlation_version,
            "correlation_policy_sha256": policy.semantic_sha256,
            "lineage": policy.implementation_lineage_version,
        },
        row_correlation_rule_order=row_correlation_rule_order(rules=policy.row_rules),
        completed_row_projection={
            "version": 1,
            "selected": dict(selected),
            "accepted_control_policy": receipt["correlation_policy"],
            "added_sessions": len(selected_dates),
            "producer_decisions": [deepcopy(item["producer"]) for item in additions],
            "preserved_current_source_ownership": True,
        },
    )
    result["serving_ownership"] = assignment_handoff.serving_ownership(
        result, selected_parts=result["assignment_handoffs"]
    )
    return {
        "receipt": result,
        "boundaries": result_boundaries,
        "changed_kinds": changed,
        "added_source_view_rows": added_rows,
    }

"""Evaluate only new predecessor rows against a completed canonical control."""

from datetime import date
from types import SimpleNamespace

from libs.alpaca_end_of_day_security_correlation import split_predecessor_candidate
from libs.alpaca_end_of_day_security_correlation.uuid_lineage import UuidLineageEdge
from libs.alpaca_lineage_build.completed_row_projection import _accepted_predecessor, protected_non_observation
from libs.alpaca_pricing_download.contract import ADJUSTMENTS, FIELDS

from . import accept_report


def _segments(boundaries, adjustment="raw"):
    return [
        segment
        for boundary in boundaries.values()
        for entry in boundary["adjustments"]
        if entry["adjustment"] == adjustment
        for segment in entry["segments"]
    ]


def evaluate(metadata, completed_pair, symbol, raw_rows):
    """Keep the original control and its numbers closed; assess only new rows.

    The caller assembles raw prices for this new inference under the captured
    generation. Completed control parity makes the captured publications the
    control; no control correlation, membership or numerical selection runs.
    The completed paired operation materialized the complete selected sources;
    its unchanged control and current-source result establish view agreement.
    A current endpoint proof alone does not establish historical source scope.
    """
    accept_report(completed_pair, "run", allow_previous=True)
    groups = [group for group in completed_pair["groups"] if symbol in group["group"]]
    if len(groups) != 1:
        raise ValueError("predecessor continuation requires one completed affected group")
    group = groups[0]
    if (
        completed_pair.get("execution_complete") is not True
        or completed_pair.get("status") != "complete"
        or completed_pair.get("mode") != "paired_same_inputs"
        or completed_pair.get("scope", {}).get("selection") != "selected_complete_groups"
        or group.get("mode") != "paired_same_inputs"
        or set(group["baseline"]["pricing_generations"]) != set(group["group"])
        or group["baseline"].get("unavailable_pricing")
        or not group["published_to_control"]["parity"]
        or metadata["store"] != completed_pair["store"]
        or metadata["selector"] != completed_pair["scope"]["selector"]
        or metadata["receipt_generations"] != group["baseline"]["receipt_generations"]
        or sorted(metadata["group"]) != sorted(group["group"])
    ):
        raise ValueError("completed control does not apply to the captured publication")
    receipts = metadata["receipts"]
    receipt = receipts[symbol]
    proof = receipt.get("current_source_ownership")
    if proof is None or proof.get("version") not in (4, 5):
        raise ValueError("completed full-source control has no applicable current-source decision")
    if any(
        receipts[name]["input_sources"][name] != generation
        for name, generation in group["baseline"]["pricing_generations"].items()
    ):
        raise ValueError("completed control selects different source generations")
    edges = []
    unique_edges = {
        (value.get("corporate_action_id"), value["edge_type"]): value
        for selected in receipts.values()
        for value in selected["uuid_lineage_edges"]
    }
    for value in unique_edges.values():
        if "sourced_fact_id" in value or not value.get("corporate_action_id"):
            continue
        edges.append(
            UuidLineageEdge(
                value["edge_type"],
                value["corporate_action_id"],
                date.fromisoformat(value["effective_date"]),
                *(value["predecessor"][key] for key in ("asset_id", "symbol", "cusip")),
                *(value["successor"][key] for key in ("asset_id", "symbol", "cusip")),
            )
        )
    return _evaluate_selected(metadata, completed_pair, symbol, raw_rows, group, receipt, edges, proof)


def _evaluate_selected(metadata, completed_pair, symbol, raw_rows, group, receipt, edges, proof):
    receipts = metadata["receipts"]
    raw_rows = [dict(zip(FIELDS, row)) if not isinstance(row, dict) else row for row in raw_rows]
    request = receipt["pricing_request"]
    source = {
        "adjustment": "raw",
        "requested_symbol": symbol,
        "asof": request["asof"],
        "request_to": request["end_exclusive"],
    }
    dates = tuple(date.fromisoformat(row["t"][:10]) for row in raw_rows)
    work = [(SimpleNamespace(rows=raw_rows), source, dates)]
    complete_sources = {symbol: work}
    for name in group["group"]:
        if name == symbol:
            continue
        summary = receipts[name]["assignment_summary"]["raw"]
        complete_sources[name] = [
            (
                None,
                None,
                (
                    date.fromisoformat(summary["first_timestamp"][:10]),
                    date.fromisoformat(summary["last_session"]),
                ),
            )
        ]
    interval = split_predecessor_candidate.assess(
        symbol,
        receipt["evidence"],
        edges,
        work,
        SimpleNamespace(
            all_authenticated_adjustments_agree=True, authenticated_adjustment_count=len(ADJUSTMENTS)
        ),
        SimpleNamespace(asset_id=proof["asset_id"]),
        complete=True,
        complete_sources=complete_sources,
        issues=receipt["evidence_issues"],
        peer_lineages=tuple(selected["evidence"] for selected in receipts.values()),
    )
    result = {
        "mode": "new_predecessor_rows_from_completed_control",
        "group": group["group"],
        "symbol": symbol,
        "baseline": group["baseline"],
        "control_kind": "accepted_publication_no_replay",
        "control_policy": completed_pair["control_policy"],
        "rule": split_predecessor_candidate.NAME,
        "interval": interval.as_report_object() if interval else None,
        "new_sessions": [],
        "new_source_view_rows": 0,
        "existing_assignments_reused": True,
        "existing_numerical_decisions_reused": True,
        "membership_changed": False,
    }
    if interval is None:
        return result
    segments = _segments(metadata["boundaries"][symbol])
    eligible = [day.isoformat() for day in dates if interval.contains(day)]
    new_dates = [
        day
        for day in eligible
        if any(
            segment["branch"] == "uncorrelated" and segment["from"] <= day <= segment["to"]
            for segment in segments
        )
        and not any(
            protected_non_observation(segment) and segment["from"] <= day <= segment["to"]
            for segment in segments
        )
    ]
    memberships = [
        item for item in receipt["identity_memberships"] if interval.asset_id in item["member_alpaca_asset_ids"]
    ]
    if len(memberships) != 1:
        raise ValueError("new predecessor rows have no unique accepted membership")
    identity = memberships[0]
    if any(
        segment.get("security_identity", {}).get("security_id") == identity["security_id"]
        for name in group["group"]
        if name != symbol
        for segment in _segments(metadata["boundaries"][name])
    ):
        raise ValueError("new predecessor rows require a fresh cross-source numerical contest")
    result.update(
        new_sessions=new_dates,
        new_source_view_rows=len(new_dates) * len(ADJUSTMENTS),
        canonical_security={
            "alpaca_asset_id": interval.asset_id,
            "cusip": interval.cusip,
            "security_id": identity["security_id"],
        },
        observation_selection="selected",
        observation_tickers=[symbol],
        evidence_limits=[
            "no ownership inferred before the first positive predecessor CUSIP observation",
            "existing current-source bounds remain unchanged",
        ],
    )
    return result


def accept_completed_result(metadata, completed_pair, decision):
    """Accept a full predecessor output under its recorded operation bindings.

    This owning retained-result ingress accepts the complete legacy output of
    this module, never a caller-authored decision or an inference assertion.
    It subtracts already completed non-observation dispositions; it never fills
    missing ownership, dates or numerical conclusions from partial examples.
    """
    accept_report(completed_pair, "run", allow_previous=True)
    symbol = decision.get("symbol")
    groups = [group for group in completed_pair["groups"] if symbol in group["group"]]
    if len(groups) != 1:
        raise ValueError("completed predecessor output has no selected control group")
    group = groups[0]
    if (
        decision.get("mode") != "new_predecessor_rows_from_completed_control"
        or decision.get("control_kind") != "accepted_publication_no_replay"
        or decision.get("rule") != split_predecessor_candidate.NAME
        or decision.get("baseline") != group["baseline"]
        or decision.get("control_policy") != completed_pair["control_policy"]
        or decision.get("group") != group["group"]
        or metadata["store"] != completed_pair["store"]
        or metadata["selector"] != completed_pair["scope"]["selector"]
        or metadata["receipt_generations"] != group["baseline"]["receipt_generations"]
        or sorted(metadata["group"]) != sorted(group["group"])
        or group.get("mode") != "paired_same_inputs"
        or set(group["baseline"]["pricing_generations"]) != set(group["group"])
        or group["baseline"].get("unavailable_pricing")
        or any(
            metadata["receipts"][name]["input_sources"] != group["baseline"]["pricing_generations"]
            for name in group["group"]
        )
        or completed_pair.get("mode") != "paired_same_inputs"
        or completed_pair.get("execution_complete") is not True
        or completed_pair.get("status") != "complete"
        or completed_pair["scope"].get("selection") != "selected_complete_groups"
        or not group["published_to_control"]["parity"]
        or not decision.get("interval")
        or not decision.get("canonical_security")
        or decision.get("observation_selection") != "selected"
        or decision.get("observation_tickers") != [symbol]
        or not isinstance(decision.get("new_sessions"), list)
        or decision.get("new_source_view_rows") != len(decision["new_sessions"]) * len(ADJUSTMENTS)
    ):
        raise ValueError("incomplete or differently bound completed predecessor output")
    segments = _segments(metadata["boundaries"][symbol])
    preserved = [
        day
        for day in decision["new_sessions"]
        if any(
            protected_non_observation(segment) and segment["from"] <= day <= segment["to"]
            for segment in segments
        )
    ]
    selected = [day for day in decision["new_sessions"] if day not in set(preserved)]
    accepted = {
        **decision,
        "new_sessions": selected,
        "new_source_view_rows": len(selected) * len(ADJUSTMENTS),
        "preserved_non_observation_sessions": preserved,
    }
    return _accepted_predecessor(metadata, accepted, completed_pair)

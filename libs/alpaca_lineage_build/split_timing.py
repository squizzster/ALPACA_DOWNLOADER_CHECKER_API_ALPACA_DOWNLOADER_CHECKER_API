"""Carry the split-timing producer's three witnessed sessions across full lineage builds."""

from bisect import bisect_left
from datetime import date, timedelta

from libs.alpaca_pricing_download.contract import ADJUSTMENTS, NEW_YORK, timestamp
from libs.common.debug_trace import event

from .contract import RecoveryRequired, document_digest
from .resume import continuing_request

_NO_CONTRIBUTION = dict.fromkeys(ADJUSTMENTS, ())


def _partition(receipt, day):
    month = day[:7]
    anchor = receipt["anchor_month"]
    if month > anchor:
        return None
    if month == anchor:
        return "current_month"
    return "current_year" if month[:4] == anchor[:4] else "completed_years"


def _choices(handoff, day, pid):
    """Use the completed per-view contributor choices; empty labels mean this member did not supply the day."""
    choices = handoff.get("observation_choices")
    if choices is None:
        return None
    labels = []
    for part in choices["partitions"]:
        selected = ()
        for run in part["runs"]:
            if run["from"] <= day <= run["to"] and run["owner"] == pid and run["state"] != "superseded":
                if run["state"] not in (None, "selected") or not run["tickers"] or selected:
                    return None
                selected = tuple(run["tickers"])
        labels.append(selected)
    return {view: labels[slot] for view, slot in choices["views"].items()}


def _contribution(receipt, kind, day, pid, legacy):
    if kind is None:
        return _NO_CONTRIBUTION
    handoff = receipt.get("assignment_handoffs", {}).get(kind, {})
    if "observation_choices" in handoff:
        return _choices(handoff, day, pid)
    # Legacy ownership can prove absence across a complete partition. It
    # cannot resolve a dated choice when that identity owns any rows there.
    ownership = handoff.get("ownership")
    if ownership is None:
        return None
    key = id(ownership), pid
    if key not in legacy:
        legacy[key] = (
            _NO_CONTRIBUTION
            if ownership.keys() == _NO_CONTRIBUTION.keys()
            and all(run["owner"][0] != pid for view in ownership.values() for run in view["ownership"])
            else None
        )
    return legacy[key]


def _same_witness(previous, receipt, pid, interval, day, legacy, *, require_absence):
    old_kind, new_kind = _partition(previous, day), _partition(receipt, day)
    if old_kind is None and new_kind is None:
        return True
    old = previous.get("assignment_handoffs", {}).get(old_kind, {})
    new = receipt.get("assignment_handoffs", {}).get(new_kind, {})
    same_assignment = old_kind == new_kind and (
        previous["boundaries"][old_kind] == receipt["boundaries"][new_kind]
        or old.get("comparison")
        and old["comparison"] == new.get("comparison")
    )
    if same_assignment and not require_absence:
        return True
    after = _contribution(receipt, new_kind, day, pid, legacy)
    if after is None or (require_absence and any(after.values())):
        return False
    if same_assignment:
        return True
    before = _contribution(previous, old_kind, day, pid, legacy)
    if before is None and not require_absence and len(interval["members"]) == 1:
        # A completed single-source correction already established this owner
        # and its sole trading label on all three sessions in every view.
        return all(labels == (interval["symbol"],) for labels in after.values())
    return before == after


def pricing_change_from(previous, receipt, source):
    """Earliest potential change under the selected generation and mapping."""
    generation = previous["source_sha256"]
    change_from = None
    if receipt["source_sha256"] != generation:
        # With no applicable ancestry, every witness requires a completed
        # exclusion of this member from its numerical inputs.
        change_from = ""
        if source is not None and continuing_request(source, previous):
            change_from = next(
                (
                    item["changed_from"]
                    for item in source.get("history_changes", ())
                    if item["source_sha256"] == generation
                ),
                change_from,
            )
    return change_from


def require_rebuilt_timing(previous, receipt, source, intervals):
    change_from = pricing_change_from(previous, receipt, source)
    legacy = {}
    for pid, item in intervals.items():
        for day in (item["witness_start"], item["first"], item["witness_end"]):
            require_absence = change_from is not None and change_from <= day
            if not _same_witness(previous, receipt, pid, item, day, legacy, require_absence=require_absence):
                reason = (
                    "price history or mapping changed"
                    if require_absence
                    else "ownership or numerical selection changed"
                )
                raise RecoveryRequired(f"split timing {reason}; selected pricing recovery required")


def replace_rebuilt_timing(store, previous, receipt, source, pricing, pid, interval):
    """Reassess changed witness prices from the already assembled sole contributor."""
    from libs.alpaca_pricing_download.dated_publication import acquire_selected
    from libs.alpaca_pricing_download.dated_rename import UnsupportedInterval

    from .dated_price_publication import _action_binding_applies, action_window

    name = interval["symbol"]
    first, pivot, last = (interval[key] for key in ("witness_start", "first", "witness_end"))
    if (
        pricing is None
        or source is None
        or interval["members"] != [name]
        or interval["unavailable"]
        or receipt["input_sources"] != {name: pricing.source_sha256}
        or receipt.get("unavailable_pricing")
        or receipt["source_sha256"] != pricing.source_sha256
        or previous["source_sha256"] == pricing.source_sha256
        or not continuing_request(source, previous)
    ):
        event(
            "split_timing_replacement_blocked",
            reason="source_binding",
            has_materialized_input=pricing is not None,
            current_sources=receipt["input_sources"],
            prior_members=interval["members"],
        )
        return None
    changed = next(
        (
            change["changed_from"]
            for change in source.get("history_changes", ())
            if change["source_sha256"] == previous["source_sha256"]
        ),
        None,
    )
    if changed is None or changed > last:
        event("split_timing_replacement_blocked", reason="pricing_ancestry", changed_from=changed)
        return None

    prior_members = next(
        (
            set(item["member_alpaca_asset_ids"])
            for item in previous.get("identity_memberships", ())
            if item["security_id"] == pid
        ),
        set(),
    )
    if prior_members:
        successors = [
            item["security_id"]
            for item in receipt.get("identity_memberships", ())
            if prior_members.issubset(item["member_alpaca_asset_ids"])
        ]
        if len(successors) != 1:
            event(
                "split_timing_replacement_blocked",
                reason="identity_membership",
                previous=previous.get("identity_memberships", ()),
                current=receipt.get("identity_memberships", ()),
            )
            return None
        pid = successors[0]

    selected = dict.fromkeys(ADJUSTMENTS, (name,))
    for day in (first, pivot, last):
        handoff = receipt.get("assignment_handoffs", {}).get(_partition(receipt, day), {})
        choices = _choices(handoff, day, pid)
        if choices != selected:
            event("split_timing_replacement_blocked", reason="assignment", day=day, choices=choices)
            return None
    if not _action_binding_applies(previous, receipt, interval):
        event("split_timing_replacement_blocked", reason="provider_action")
        return None

    binding = {
        "store": str(store),
        "public_id": pid,
        "cut": pivot,
        "repair_kind": "split_timing",
        "decision_generation": document_digest(
            {"previous_token": interval["token"], "pricing": pricing.source_sha256}
        ),
    }

    def inputs():
        end = (date.fromisoformat(last) + timedelta(days=1)).isoformat()
        fields = ("timestamp", "open", "high", "low", "close", "volume", "trade_count", "vwap")
        views, converted = {}, {}
        for mode, rows in pricing.views.items():
            if id(rows) not in converted:
                start, stop = bisect_left(rows, (first,)), bisect_left(rows, (end,))
                converted[id(rows)] = {
                    "bars": [
                        {
                            **dict(zip(fields, row, strict=True)),
                            "session": timestamp(row[0]).astimezone(NEW_YORK).date().isoformat(),
                            "tickers": [name],
                        }
                        for row in rows[start:stop]
                    ]
                }
            views[mode] = converted[id(rows)]
        return {"views": views, "actions": list(action_window(receipt["evidence"], first, last))}

    try:
        result = acquire_selected(store, binding, inputs, None, members=interval["members"])
    except UnsupportedInterval as error:
        raise RecoveryRequired(f"split timing replacement is unsupported: {error}") from error
    if (
        (result["first"], result["cut"], result["witness_end"]) != (pivot, interval["cut"], last)
        or result["witnesses"] != [first, last]
        or result["symbol"] != name
    ):
        raise RecoveryRequired("split timing replacement changed its selected witness scope")
    return {
        **interval,
        "public_id": pid,
        "token": result["token"],
        "source_decision": result["source_decision"],
    }

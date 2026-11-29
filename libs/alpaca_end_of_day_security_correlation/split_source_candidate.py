"""Source bounds for an explicit split beside independent recipients."""

from typing import NamedTuple

from .action_identity import exact_cusip_lookup_asset
from .name_change import _action_dates, _known_owners, _positive_decimal, _unknown_occupancy_conflict

NAME = "bounded_explicit_split_source"


class IndependentPeerSplitBounds(NamedTuple):
    first: str
    last: str
    cusip: str
    action_id: str


def separate_spinoff_components(lineage, actions, symbol, current, first, last, overlapping, predecessor, edges):
    """Consume the accepted split endpoints; a recipient supplies no parent rows.

    This narrow candidate recognizes an earlier native spin-off whose exact
    endpoints distinguish the continuing parent from an independently observed
    recipient. Other occupants or identity links remain ordinary competing work.
    """
    parent_ids = {current["id"], predecessor[0]}
    if any(
        parent_ids.intersection((edge.predecessor_asset_id, edge.successor_asset_id))
        and not {edge.predecessor_asset_id, edge.successor_asset_id} <= parent_ids
        for edge in edges
    ):
        return set()
    separate = set()
    for action in actions.values():
        label = action.get("new_symbol")
        if (
            action.get("action_type") != "spin_off"
            or action.get("source_symbol") != symbol
            or label not in overlapping
        ):
            continue
        dates = _action_dates(
            {**action, "effective_date": action.get("ex_date") or action.get("effective_date")}
        )
        if (
            not dates
            or max(dates) >= first
            or _positive_decimal(action.get("source_rate")) is None
            or _positive_decimal(action.get("new_rate")) is None
        ):
            continue
        source = exact_cusip_lookup_asset(lineage, action.get("source_cusip"))
        recipient = exact_cusip_lookup_asset(lineage, action.get("new_cusip"))
        if (
            source is None
            or source.get("id") not in parent_ids
            or source.get("symbol") != symbol
            or recipient is None
            or recipient.get("class") != "us_equity"
            or recipient.get("symbol") != label
            or recipient.get("id") in parent_ids
            or _known_owners(lineage, label) != {recipient["id"]}
            or _unknown_occupancy_conflict(lineage, {label}, first, last)
        ):
            continue
        separate.add(label)
    return separate

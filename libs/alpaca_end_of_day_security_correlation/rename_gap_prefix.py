"""Keep a dated same-issue renamed prefix separate from later ticker reuse."""

from bisect import bisect_right
from dataclasses import dataclass
from datetime import date

from .action_identity import exact_cusip_lookup_asset, exact_symbol_lookup_asset
from .name_change import _complete_action_query_covers, _known_owners, _non_observation_conflict
from .ownership_interval_rules import TickerOwnershipInterval
from .terminal_episode import has_informative_trading, has_prolonged_carry_forward

NAME = "historical_same_issue_rename_before_reuse_gap"


@dataclass(frozen=True)
class RenameGapPrefix:
    first: date
    last: date
    asset_id: str
    cusip: str
    action_id: str
    rename_date: date
    successor_symbol: str
    interval: TickerOwnershipInterval

    def contains(self, session):
        return self.first <= session <= self.last


def assess(symbol, lineage, intervals, edges, work_items, gap):
    """Use completed gap, interval and native-edge decisions to allocate the prefix.

    The caller owns source assembly and session consensus and caches this one
    new ownership assessment across views and phases. Active status under the
    renamed alias is compatible with retirement of the old trading label.
    """
    if (
        gap is None
        or gap.current_asset_status != "active"
        or not (gap.complete_current_suffix_eligible or gap.active_current_suffix_eligible)
        or gap.right_suffix_conflicting_asset_uuid_evidence
        or not work_items
    ):
        return None
    _, source, sessions = work_items[0]
    if not sessions or source.get("requested_symbol", source.get("symbol")) != symbol:
        return None
    first, last = sessions[0], gap.left_observed_session
    stop = bisect_right(sessions, last)
    if not stop or sessions[stop - 1] != last:
        return None
    candidates = []
    for edge in edges:
        if not (
            edge.edge_type == "name_change"
            and edge.action_id
            and edge.source_fact_id is None
            and edge.predecessor_symbol == symbol
            and edge.successor_symbol != symbol
            and edge.predecessor_asset_id == edge.successor_asset_id != gap.current_asset_id
            and edge.predecessor_cusip == edge.successor_cusip
            and last < edge.effective_date < gap.right_observed_session
        ):
            continue
        owner, cusip = edge.predecessor_asset_id, edge.predecessor_cusip
        endpoint = exact_cusip_lookup_asset(lineage, cusip)
        alias = exact_symbol_lookup_asset(lineage, edge.successor_symbol)
        if (
            endpoint is None
            or alias is None
            or endpoint["id"] != owner
            or alias["id"] != owner
            or endpoint.get("symbol") != edge.successor_symbol
            or _known_owners(lineage, symbol) != {owner, gap.current_asset_id}
            or _known_owners(lineage, edge.successor_symbol) != {owner}
        ):
            continue
        matching = [
            item
            for item in intervals
            if item.identity_key() == (symbol, cusip, owner)
            and item.end_date_exclusive == edge.effective_date
            and item.contains(first)
            and item.contains(last)
        ]
        if len(matching) != 1 or any(
            item.historical_symbol == symbol
            and item.asset_id != owner
            and (item.start_date_inclusive is None or item.start_date_inclusive <= last)
            and (item.end_date_exclusive is None or item.end_date_exclusive > first)
            for item in intervals
        ):
            continue
        if not all(
            _complete_action_query_covers(lineage, symbol, day) for day in (first, gap.right_observed_session)
        ) or _non_observation_conflict(
            lineage, symbol, first, edge.effective_date, {(owner, cusip)}, {edge.action_id}
        ):
            continue
        candidates.append((edge, matching[0]))
    if len(candidates) != 1:
        return None
    if any(
        not has_informative_trading(download.rows[:stop]) or has_prolonged_carry_forward(download.rows[:stop])
        for download, _, _ in work_items
    ):
        return None
    edge, interval = candidates[0]
    return RenameGapPrefix(
        first,
        last,
        edge.predecessor_asset_id,
        edge.predecessor_cusip,
        edge.action_id,
        edge.effective_date,
        edge.successor_symbol,
        interval,
    )

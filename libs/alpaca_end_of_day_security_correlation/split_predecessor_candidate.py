"""Bounded ownership within an observed predecessor's split episode."""

from bisect import bisect_left
from datetime import timedelta

from libs.alpaca_pricing_download.contract import ADJUSTMENTS
from libs.common.us_equity_market_session_calendar import expected_market_session_coverage

from .action_identity import exact_cusip_lookup_asset
from .name_change import (
    _action_dates,
    _complete_action_query_covers,
    _known_owners,
    _non_observation_conflict,
    _traded_price,
    _unknown_occupancy_conflict,
)
from .occupancy_anchor import positive_occupancy_action_date
from .split_source_candidate import separate_spinoff_components
from .uuid_lineage import IDENTITY_PRESERVING_SPLIT_EDGE_TYPES

NAME = "bounded_explicit_split_predecessor"


def _independent_recipients(lineage, actions, symbol, edge, edges, first, dividends, peer_lineages):
    """A parent distribution can leave its own dated episode intact."""
    compatible, labels = set(), set()
    for action in actions.values():
        recipient = action.get("new_symbol")
        if action.get("action_type") != "spin_off" or action.get("source_symbol") != symbol:
            continue
        dates = _action_dates({**action, "effective_date": action.get("ex_date")})
        if not dates or max(dates) < first or min(dates) >= edge.effective_date:
            continue
        if action.get("source_cusip") != edge.predecessor_cusip or not any(
            day > max(dates) for day in dividends
        ):
            continue
        separate = separate_spinoff_components(
            lineage,
            {action["id"]: action},
            symbol,
            {"id": edge.successor_asset_id},
            edge.effective_date,
            edge.effective_date,
            {recipient},
            (edge.predecessor_asset_id, edge.predecessor_cusip),
            edges,
        )
        endpoint = exact_cusip_lookup_asset(lineage, action.get("new_cusip"))
        if not separate or endpoint is None:
            continue
        aliases = set(separate)
        for other in edges:
            if (
                other.edge_type == "name_change"
                and other.predecessor_asset_id == other.successor_asset_id == endpoint["id"]
            ):
                aliases.update((other.predecessor_symbol, other.successor_symbol))
        observations = tuple({id(peer): peer for peer in (lineage, *peer_lineages)}.values())
        for peer in observations:
            for rename in peer.get("corporate_actions", ()):
                if (
                    rename.get("action_type") == "name_change"
                    and rename.get("new_symbol") == recipient
                    and rename.get("old_cusip") == rename.get("new_cusip") == action.get("new_cusip")
                ):
                    aliases.add(rename.get("old_symbol"))
        if any(
            set().union(*(_known_owners(peer, label) for peer in observations)) != {endpoint["id"]}
            for label in aliases
        ) or any(
            _unknown_occupancy_conflict(peer, aliases, first, edge.effective_date) for peer in observations
        ):
            continue
        compatible.add(action["id"])
        labels.update(aliases)
    return compatible, labels


def assess(
    symbol,
    lineage,
    edges,
    work,
    consensus,
    current,
    *,
    complete,
    complete_sources,
    issues=(),
    peer_lineages=(),
):
    """Produce only a new predecessor interval; never enlarge a current claim.

    ``edges``, ``consensus`` and ``current`` are completed producer decisions.
    Their original inputs are not revalidated. New work is confined to the
    predecessor's own positive CUSIP evidence and the selected preceding rows.
    """
    from .ownership_interval_rules import AppliedOwnershipIntervalRule, TickerOwnershipInterval
    from .terminal_episode import has_informative_trading, has_prolonged_carry_forward

    if not complete or current is None or not work:
        return None
    if not consensus.all_authenticated_adjustments_agree or consensus.authenticated_adjustment_count != len(
        ADJUSTMENTS
    ):
        return None
    candidates = [
        edge
        for edge in edges
        if edge.edge_type in IDENTITY_PRESERVING_SPLIT_EDGE_TYPES
        and edge.predecessor_symbol == edge.successor_symbol == symbol
        and edge.successor_asset_id == current.asset_id
    ]
    if len(candidates) != 1:
        return None
    edge = candidates[0]
    owners = {
        (edge.predecessor_asset_id, edge.predecessor_cusip),
        (edge.successor_asset_id, edge.successor_cusip),
    }
    owner_ids = {identifier for identifier, _ in owners}
    if (
        None in owner_ids
        or not edge.predecessor_cusip
        or not edge.successor_cusip
        or not _known_owners(lineage, symbol) <= owner_ids
        or any(
            owner_ids.intersection((other.predecessor_asset_id, other.successor_asset_id))
            and not {other.predecessor_asset_id, other.successor_asset_id} <= owner_ids
            for other in edges
        )
    ):
        return None
    actions = {action.get("id"): action for action in lineage.get("corporate_actions", ())}
    dividends = {}
    for action in actions.values():
        if action.get("action_type") != "cash_dividend":
            continue
        try:
            day = positive_occupancy_action_date(action, symbol, edge.predecessor_cusip)
        except (KeyError, TypeError, ValueError, ArithmeticError):
            continue
        if day is not None and day < edge.effective_date:
            dividends[day] = action["id"]
    if not dividends:
        return None
    first = min(dividends)
    if not all(_complete_action_query_covers(lineage, symbol, day) for day in (first, edge.effective_date)):
        return None
    for issue in issues:
        references = (issue.get("action_id") or issue.get("corporate_action_id"),)
        if references == (None,):
            references = issue.get("action_ids", ())
        facts = [actions.get(identifier) for identifier in references] or [issue.get("action")]
        for fact in facts:
            if fact is None:
                return None
            dates = _action_dates({**fact, "effective_date": fact.get("ex_date") or fact.get("effective_date")})
            if not dates or max(dates) >= first:
                return None
    allowed, independent = _independent_recipients(
        lineage,
        actions,
        symbol,
        edge,
        edges,
        first,
        dividends,
        peer_lineages,
    )
    if _non_observation_conflict(
        lineage, symbol, first, edge.effective_date - timedelta(days=1), owners, allowed | {edge.action_id}
    ):
        return None
    if any(
        name != symbol
        and name not in independent
        and any(days and days[0] < edge.effective_date and days[-1] >= first for _, _, days in items)
        for name, items in complete_sources.items()
    ):
        return None
    raw = next(
        ((download, source, days) for download, source, days in work if source["adjustment"] == "raw"), None
    )
    if raw is None:
        return None
    download, source, days = raw
    if source["requested_symbol"] != symbol or source["asof"] != source["request_to"][:10]:
        return None
    left, right = bisect_left(days, first), bisect_left(days, edge.effective_date)
    expected = expected_market_session_coverage(first.isoformat(), edge.effective_date.isoformat()).session_dates
    if not expected or tuple(day.isoformat() for day in days[left:right]) != expected:
        return None
    rows = download.rows[left:right]
    if (
        not _traded_price(rows[0])
        or not _traded_price(rows[-1])
        or not has_informative_trading(rows)
        or has_prolonged_carry_forward(rows)
    ):
        return None
    return TickerOwnershipInterval(
        symbol,
        edge.predecessor_cusip,
        edge.predecessor_asset_id,
        first,
        edge.effective_date,
        (AppliedOwnershipIntervalRule(1, NAME, (dividends[first], edge.action_id, *sorted(allowed))),),
    )

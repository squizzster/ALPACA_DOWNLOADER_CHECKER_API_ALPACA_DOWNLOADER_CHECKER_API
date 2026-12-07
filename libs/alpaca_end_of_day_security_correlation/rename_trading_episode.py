"""Bound a retired common-stock episode and its observed successor handoff."""

from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import date

from .action_identity import exact_cusip_lookup_asset
from .name_change import (
    _action_dates,
    _complete_action_query_covers,
    _rows_equal,
    _traded_price,
    action_labels,
)
from .occupancy_anchor import positive_occupancy_action_date
from .retired_continuation import _complete_grid
from .terminal_episode import has_informative_trading, shared_inert_bridges
from .uuid_lineage import IDENTITY_PRESERVING_SPLIT_EDGE_TYPES

NAME = "rename_trading_episode_after_prolonged_carry"


@dataclass(frozen=True)
class RenameTradingEpisode:
    former: str
    successor: str
    asset_id: str
    carry_first: date
    first: date
    former_last: date
    successor_first: date
    process_date: date


def _distinct_components(lineage, rename, first, destination):
    matches = []
    for action in lineage["corporate_actions"]:
        if action.get("action_type") != "unit_split" or action.get("new_symbol") != rename["old_symbol"]:
            continue
        cusip = action.get("new_cusip")
        if cusip == rename["old_cusip"] or _action_dates(action) != {first}:
            continue
        try:
            if positive_occupancy_action_date(action, rename["old_symbol"], cusip) != first:
                continue
        except (ArithmeticError, KeyError, TypeError, ValueError):
            continue
        unit = exact_cusip_lookup_asset(lineage, action.get("old_cusip"))
        common = exact_cusip_lookup_asset(lineage, cusip)
        if (
            unit
            and common
            and (unit["symbol"], common["symbol"]) == (action["old_symbol"], rename["old_symbol"])
            and len({unit["id"], common["id"], destination}) == 3
        ):
            matches.append(action)
    return matches[0] if len(matches) == 1 else None


def _has_conflict(peers, symbols, first, process, supported_ids):
    for evidence in peers:
        for action in evidence.get("corporate_actions", ()):
            if not symbols.intersection(action_labels(action)) or action.get("id") in supported_ids:
                continue
            dates = _action_dates(action)
            if not dates or any(first <= day <= process for day in dates):
                return True
        for occupant in evidence.get("symbol_occupancy_evidence", ()):
            if occupant.get("symbol") not in symbols:
                continue
            for record in occupant.get("evidence", ()):
                if record.get("action_id") in supported_ids:
                    continue
                try:
                    day = date.fromisoformat(record["process_date"])
                except (KeyError, TypeError, ValueError):
                    return True
                if first <= day <= process:
                    return True
    return False


def assess(rename, lineage, edges, old_work, new_work, old, new, peers):
    """Use prepared source grids once. Raw equality identifies a duplicated tape only."""
    former, successor = rename["old_symbol"], rename["new_symbol"]
    if former == successor or rename.get("effective_date") or rename.get("ex_date"):
        return None
    matching = [
        edge
        for edge in edges
        if edge.edge_type == "name_change"
        and {former, successor}.intersection((edge.predecessor_symbol, edge.successor_symbol))
    ]
    if len(matching) != 1:
        return None
    edge = matching[0]
    if (
        edge.action_id != rename.get("id")
        or edge.predecessor_asset_id != edge.successor_asset_id
        or edge.predecessor_cusip != edge.successor_cusip
    ):
        return None
    process = edge.effective_date
    if old is None or new is None:
        return None
    old_rows, old_source, old_days = old
    new_rows, new_source, new_days = new
    if (old_source["feed"], old_source["timeframe"]) != (new_source["feed"], new_source["timeframe"]):
        return None
    former_last = old_days[-1]
    new_start, new_stop = bisect_right(new_days, former_last), bisect_right(new_days, process)
    if new_stop - new_start < 2 or new_days[new_stop - 1] != process:
        return None
    handoff = new_days[new_start:new_stop]
    if not _complete_grid((former_last, *handoff)):
        return None
    component = _distinct_components(lineage, rename, handoff[0], edge.successor_asset_id)
    if component is None:
        return None
    bridges = shared_inert_bridges(old_work)
    if len(bridges) != 1:
        return None
    carry_start, carry_end = bridges[0]
    episode = old_days[carry_end + 1 :]
    first = episode[0]
    if not _complete_grid(episode) or not all(
        _complete_action_query_covers(lineage, symbol, day)
        for symbol in (former, successor)
        for day in (old_days[0], process)
    ):
        return None
    for download, _, _ in old_work:
        traded = download.rows[carry_end + 1 :]
        if not has_informative_trading(traded) or any(_traded_price(row) is None for row in traded):
            return None
    for download, _, _ in new_work:
        traded = download.rows[new_start:new_stop]
        if not has_informative_trading(traded) or any(_traded_price(row) is None for row in traded):
            return None
    overlap = bisect_left(new_days, first)
    if new_days[overlap:new_start] != episode or not _rows_equal(
        old_rows[carry_end + 1 :], new_rows[overlap:new_start], ("t", "o", "h", "l", "c", "v", "n", "vw")
    ):
        return None
    supported_ids = {edge.action_id, component["id"]}
    supported_ids.update(
        later.action_id
        for later in edges
        if later.edge_type in IDENTITY_PRESERVING_SPLIT_EDGE_TYPES
        and later.predecessor_symbol == later.successor_symbol == successor
        and later.predecessor_asset_id == edge.successor_asset_id
        and later.effective_date > process
    )
    if _has_conflict(peers, {former, successor}, old_days[0], process, supported_ids):
        return None
    return RenameTradingEpisode(
        former,
        successor,
        edge.successor_asset_id,
        old_days[carry_start],
        first,
        former_last,
        handoff[0],
        process,
    )

"""Bound a current component episode independently of anonymous earlier trading."""

from dataclasses import asdict, dataclass
from datetime import date
from itertools import groupby

from libs.alpaca_pricing_download.contract import ADJUSTMENTS

from .action_identity import exact_cusip_lookup_asset, exact_symbol_lookup_asset
from .current_symbol_reuse import (
    _complete_corporate_action_query,
    _consensus_has_every_adjustment,
    _current_identity,
)
from .name_change import (
    _action_dates,
    _known_owners,
    _non_observation_conflict,
    _terminal_carry_value,
    _traded_price,
    action_labels,
)
from .occupancy_anchor import positive_occupancy_action_date
from .terminal_episode import has_informative_trading
from .ticker_reuse_gap import COMPLETE_CURRENT_SUFFIX_MINIMUM_GAP_SESSIONS

NAME = "unit_component_current_episode_after_prolonged_carry"
NON_OBSERVATION_REASON = "unit_component_pre_entry_carry_non_observation"


@dataclass(frozen=True)
class UnitOriginEpisodeBounds:
    symbol: str
    asset_id: str
    cusip: str
    first: date
    last: date
    inert_first: date
    inert_last: date
    action_id: str

    def to_report(self):
        return {
            "version": 1,
            **{
                key: value.isoformat() if isinstance(value, date) else value
                for key, value in asdict(self).items()
            },
        }


def _active(endpoint):
    return endpoint is not None and (
        endpoint.get("class") == "us_equity"
        and endpoint.get("status") == "active"
        and endpoint.get("tradable") is True
        and endpoint.get("exchange") not in (None, "", "OTC")
    )


def _unit_anchor(symbol, lineage, current, cusip):
    actions = [
        action
        for action in lineage.get("corporate_actions", ())
        if action.get("action_type") == "unit_split" and action.get("new_symbol") == symbol
    ]
    if len(actions) != 1:
        return None
    action = actions[0]
    try:
        when = positive_occupancy_action_date(action, symbol, cusip)
        if when is None or _action_dates(action) != {when} or action.get("new_cusip") != cusip:
            return None
    except (ArithmeticError, KeyError, TypeError, ValueError):
        return None
    endpoints = [
        exact_cusip_lookup_asset(lineage, action[role + "_cusip"]) for role in ("old", "new", "alternate")
    ]
    if (
        any(not _active(endpoint) for endpoint in endpoints)
        or len({endpoint["id"] for endpoint in endpoints}) != 3
        or endpoints[1]["id"] != current["id"]
        or any(
            endpoint.get("symbol") != action[role + "_symbol"]
            or _known_owners(lineage, action[role + "_symbol"]) != {endpoint["id"]}
            for role, endpoint in zip(("old", "new", "alternate"), endpoints)
        )
    ):
        return None
    return when, action, endpoints


def _inert_blocks(rows):
    blocks, offset = [], 0
    for value, group in groupby(rows, _terminal_carry_value):
        count = sum(1 for _ in group)
        if value is not None and count >= COMPLETE_CURRENT_SUFFIX_MINIMUM_GAP_SESSIONS:
            blocks.append((offset, offset + count))
        offset += count
    return blocks


def assess(symbol, lineage, work_items, consensus, *, complete, complete_sources):
    """Bound a newly traded component without assigning its anonymous old episode.

    Complete pricing and session consensus are producer inputs, consumed without
    replaying their checks. This new assessment establishes only the native
    unit relationship and the price/activity separation between two episodes.
    A component action on its own never dates the start of an existing history.
    """
    if not complete or consensus is None or not _consensus_has_every_adjustment(consensus):
        return None
    views = {
        context["adjustment"]: (download.rows, context, sessions) for download, context, sessions in work_items
    }
    if set(views) != set(ADJUSTMENTS) or len(work_items) != len(ADJUSTMENTS):
        return None
    raw, context, sessions = views["raw"]
    if not sessions or context.get("requested_symbol", context.get("symbol")) != symbol:
        return None
    identity = _current_identity(lineage, symbol)
    current = exact_symbol_lookup_asset(lineage, symbol)
    if identity is None or not _active(current) or _known_owners(lineage, symbol) != {identity[0]}:
        return None
    if lineage.get("unresolved_cusips"):
        return None
    asset_id, cusip, _, _ = identity
    anchored = _unit_anchor(symbol, lineage, current, cusip)
    if anchored is None:
        return None
    when, action, endpoints = anchored
    labels = {action[role + "_symbol"] for role in ("old", "new", "alternate")}
    if set(complete_sources) != labels or not _complete_corporate_action_query(
        lineage, sessions[0], sessions[-1]
    ):
        return None
    owners = {
        (endpoint["id"], action[role + "_cusip"])
        for role, endpoint in zip(("old", "new", "alternate"), endpoints)
    }
    if any(
        _non_observation_conflict(lineage, label, sessions[0], sessions[-1], owners, {action["id"]})
        for label in labels
    ):
        return None
    # An independently dated earlier claim on these components is contrary
    # evidence, including a dividend for the current common CUSIP.
    for other in lineage.get("corporate_actions", ()):
        if other.get("id") == action["id"] or not labels.intersection(action_labels(other)):
            continue
        dates = _action_dates({**other, "effective_date": other.get("ex_date") or other.get("effective_date")})
        if not dates or min(dates) < when:
            return None
    blocks = _inert_blocks(raw)
    if len(blocks) != 1:
        return None
    first, stop = blocks[0]
    if (
        not 0 < first < stop < len(sessions)
        or sessions[stop] != when
        or not has_informative_trading(raw[:first])
    ):
        return None
    for rows, _, _ in views.values():
        left, resumed = _traded_price(rows[first - 1]), _traded_price(rows[stop])
        values = [_terminal_carry_value(row) for row in rows[first:stop]]
        if (
            left is None
            or resumed is None
            or not values
            or values[0] is None
            or any(value != values[0] for value in values)
            or values[0] != left[-1]
            or not has_informative_trading(rows[stop:])
        ):
            return None
    return UnitOriginEpisodeBounds(
        symbol, asset_id, cusip, when, sessions[-1], sessions[first], sessions[stop - 1], action["id"]
    )

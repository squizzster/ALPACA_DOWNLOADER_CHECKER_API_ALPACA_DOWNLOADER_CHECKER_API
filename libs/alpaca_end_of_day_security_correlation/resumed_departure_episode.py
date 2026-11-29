"""Allocate a resumed literal tape after a native former-label departure."""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from .action_identity import exact_cusip_lookup_asset
from .name_change import (
    _action_dates,
    _complete_action_query_covers,
    _known_owners,
    _terminal_carry_value,
    _traded_price,
    action_labels,
)
from .terminal_episode import has_informative_trading, has_prolonged_carry_forward, shared_inert_bridges


@dataclass(frozen=True)
class ResumedDepartureBounds:
    first: str
    last: str
    departed_asset_id: str
    departure_action_id: str
    departure_date: str
    inert_first: str
    inert_last: str
    observed_at: str


def _departure(symbol, lineage, intervals, current, day, preceding):
    candidates = []
    for action in lineage.get("corporate_actions", ()):
        if not (
            action.get("action_type") == "name_change"
            and action.get("old_symbol") == symbol
            and action.get("new_symbol") not in (None, "", symbol)
            and action.get("id")
            and _action_dates(action) == {day}
        ):
            continue
        prior = exact_cusip_lookup_asset(lineage, action.get("old_cusip"))
        if prior is None or prior["id"] == current["id"]:
            continue
        matching = [
            item
            for item in intervals
            if (item.historical_symbol, item.asset_id, item.cusip)
            == (symbol, prior["id"], action.get("old_cusip"))
            and item.contains(preceding)
            and item.end_date_exclusive in (None, day)
        ]
        if len(matching) == 1 and _known_owners(lineage, symbol) == {prior["id"], current["id"]}:
            candidates.append((prior, action, matching[0]))
    return candidates[0] if len(candidates) == 1 else None


def _competing_claim(lineage, symbol, current, action, first, last):
    for field in ("symbol_occupancy_evidence", "input_symbol_occupants"):
        for occupant in lineage.get(field, ()):
            if occupant.get("symbol") != symbol or occupant.get("asset_id") == current["id"]:
                continue
            records = occupant.get("evidence") or ()
            if not records:
                return True
            for record in records:
                if record.get("action_id") == action["id"]:
                    continue
                dates = _action_dates(record)
                if not dates or any(first <= day <= last for day in dates):
                    return True
    for other in lineage.get("corporate_actions", ()):
        if other.get("id") == action["id"] or symbol not in action_labels(other):
            continue
        dates = _action_dates({**other, "effective_date": other.get("ex_date") or other.get("effective_date")})
        if dates and all(day < first or day > last for day in dates):
            continue
        if other.get("action_type") in {"cash_dividend", "capital_gain"}:
            owner = exact_cusip_lookup_asset(lineage, other.get("cusip"))
            if owner is not None and owner["id"] == current["id"]:
                continue
        return True
    return False


def _successor_copy(action, edges, sources, raw, sessions, source):
    # Follow completed native transitions, not current label spellings. Source
    # materialization belongs to the caller; absent peers never trigger a read.
    labels = {action["new_symbol"]}
    pending = list(labels)
    while pending:
        label = pending.pop()
        for edge in edges:
            if edge.predecessor_symbol == label and edge.successor_symbol not in labels:
                labels.add(edge.successor_symbol)
                pending.append(edge.successor_symbol)
    selected = dict(zip(sessions, raw))
    fields = ("o", "h", "l", "c", "v", "n", "vw")
    for label in labels:
        for download, context, dates in sources.get(label, ()):
            if context["adjustment"] != "raw" or any(
                context.get(key) != source.get(key) for key in ("feed", "timeframe")
            ):
                continue
            overlap = [(selected[day], row) for day, row in zip(dates, download.rows) if day in selected]
            if not has_informative_trading([left for left, _ in overlap]):
                continue
            if all(
                all(Decimal(str(left[key])) == Decimal(str(right[key])) for key in fields)
                for left, right in overlap
            ):
                return True
    return False


def assess(symbol, lineage, intervals, edges, work_items, *, current_asset, observed_at, complete_sources):
    """Consume prepared source consensus and an accepted current UUID witness.

    The caller owns source completeness, common context, session consensus and
    witness applicability. This producer decides only the new ownership bounds;
    neither an endpoint observation nor differing prices alone dates an issuer.
    """
    if not observed_at or not work_items:
        return None
    _, source, sessions = work_items[0]
    if (
        not sessions
        or source.get("requested_symbol", source.get("symbol")) != symbol
        or source.get("asof") != source.get("request_to", "")[:10]
    ):
        return None
    bridges = shared_inert_bridges(work_items)
    if len(bridges) != 1:
        return None
    first, last = bridges[0]
    resumed = last + 1
    departure = sessions[first]
    selected = _departure(symbol, lineage, intervals, current_asset, departure, sessions[first - 1])
    if selected is None:
        return None
    prior, action, departed_interval = selected
    through = date.fromisoformat(source["request_to"][:10])
    if not all(_complete_action_query_covers(lineage, symbol, day) for day in (departure, through)):
        return None
    if _competing_claim(lineage, symbol, current_asset, action, departure, through):
        return None
    if any(
        item.historical_symbol == symbol
        and item is not departed_interval
        and item.asset_id != current_asset["id"]
        and (item.start_date_inclusive is None or item.start_date_inclusive <= sessions[-1])
        and (item.end_date_exclusive is None or item.end_date_exclusive > sessions[resumed])
        for item in intervals
    ):
        return None
    if any(
        current_asset["id"] in (edge.predecessor_asset_id, edge.successor_asset_id)
        and departure <= edge.effective_date <= sessions[-1]
        for edge in edges
    ):
        return None
    raw = None
    for download, context, _ in work_items:
        rows = download.rows
        previous = _traded_price(rows[first - 1])
        suffix = rows[resumed:]
        if (
            previous is None
            or _terminal_carry_value(rows[first]) != previous[-1]
            or _traded_price(suffix[0]) is None
            or not has_informative_trading(suffix)
            or has_prolonged_carry_forward(suffix)
        ):
            return None
        if context["adjustment"] == "raw":
            raw = suffix
    if _successor_copy(action, edges, complete_sources, raw, sessions[resumed:], source):
        return None
    return ResumedDepartureBounds(
        sessions[resumed].isoformat(),
        sessions[-1].isoformat(),
        prior["id"],
        action["id"],
        departure.isoformat(),
        departure.isoformat(),
        sessions[last].isoformat(),
        observed_at,
    )

"""Select a retained native own-symbol observation within the pricing scope."""

from datetime import date, datetime, time

from libs.alpaca_pricing_download.contract import NEW_YORK
from libs.common.us_equity_market_session_calendar import regular_market_hours, surrounding_market_sessions

from .name_change import _action_dates, _complete_action_query_covers, _known_owners, action_labels


def observed_at(symbol, lineage, source, last, current, retained=None):
    """Keep an individual paired observation distinct from a later catalogue refresh."""
    rivals = _known_owners(lineage, symbol) - {current["id"]}
    former = {
        item["id"]
        for item in lineage.get("identities", ())
        if item.get("status") == "inactive" or item.get("symbol") != symbol
    }
    if not rivals or not rivals <= former:
        return None
    lookups = [
        item
        for item in lineage.get("asset_lookups", ())
        if item.get("lookup_kind") == "symbol" and item.get("lookup") == symbol
    ]
    if len(lookups) != 1:
        return None
    current_lookup = lookups[0]
    candidates = [(current_lookup, lineage.get("catalogue_observed_at_utc"))]
    if isinstance(retained, dict):
        candidates.append((retained, retained.get("catalogue_observed_at_utc")))
    try:
        cutoff = date.fromisoformat(source["asof"])
    except (KeyError, TypeError, ValueError):
        return None
    neighbours = surrounding_market_sessions(last.isoformat())
    if not neighbours:
        return None
    next_session = date.fromisoformat(neighbours[-1])
    opening = time.fromisoformat(regular_market_hours(next_session.isoformat())[0])
    if cutoff > next_session or not all(
        _complete_action_query_covers(lineage, symbol, day) for day in (last, cutoff)
    ):
        return None
    for action in lineage.get("corporate_actions", ()):
        if symbol not in action_labels(action):
            continue
        days = _action_dates({**action, "effective_date": action.get("ex_date") or action.get("effective_date")})
        if not days or any(last <= day <= cutoff for day in days):
            return None
    for lookup, stamp in candidates:
        if not (
            lookup.get("lookup_kind") == "symbol"
            and lookup.get("lookup") == symbol
            and lookup.get("source") == "asset_catalogue"
            and lookup.get("found") is True
            and isinstance(lookup.get("asset"), dict)
            and all(
                lookup["asset"].get(key) == current.get(key)
                for key in ("id", "symbol", "class", "exchange", "status", "tradable")
            )
        ):
            continue
        try:
            observed = datetime.fromisoformat(stamp)
        except (TypeError, ValueError):
            continue
        if observed.tzinfo is None:
            continue
        local = observed.astimezone(NEW_YORK)
        if last <= local.date() <= cutoff and (local.date(), local.time()) < (next_session, opening):
            return observed.isoformat()
    return None
